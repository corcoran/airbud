# airflow-tui

A keyboard-driven terminal app for watching Apache Airflow. It connects to several Airflow instances, such as production and staging on Amazon MWAA, and puts failures, schedules, logs and code a few keys away.

Version 1 is read-only. It never changes anything in Airflow.

![airflow-tui opening a DAG, reading a failing task's log, checking the schedule and looking at variables](docs/assets/hero.gif)

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="docs/assets/dag-list.png" alt="DAG list"><br>Failing DAGs first, then DAGs that failed in the last 24 hours, then the rest. An import error banner sits at the top</td>
    <td width="50%"><img src="docs/assets/details.png" alt="DAG details"><br>One column per run, one row per task, with run durations above. The panel below shows the selected run or task</td>
  </tr>
  <tr>
    <td><img src="docs/assets/log.png" alt="Task log"><br>Task log, opened at its first error. Paths into your DAG files are underlined when the file is on your machine</td>
    <td><img src="docs/assets/today.png" alt="Schedule, Today tab"><br>Every DAG on one time axis: what ran, what failed and what is still expected today</td>
  </tr>
  <tr>
    <td><img src="docs/assets/week.png" alt="Schedule, Week tab"><br>The last 7 days: did every scheduled run happen, and on time?</td>
    <td><img src="docs/assets/variables.png" alt="Variables"><br>Variables. Values that look secret stay hidden until you press <code>r</code></td>
  </tr>
</table>

The images and the GIF come from [`demo/record.sh`](demo/README.md), which runs the app against a throwaway Airflow with fake data.

## Features

- **Several instances, one key to switch.** Every instance's failure count stays visible in the bar at the top. Switching keeps you on the same screen and DAG. If the DAG is not on the other instance, you land on the nearest screen that exists, with a note saying why.
- **DAG list.** Failing DAGs first. A banner shows files that fail to import. Tags come from Airflow and from a local file, and you pick them with the number keys.
- **DAG details.** Run columns with duration bars, a grid of every task in every run, mapped tasks summarized in one cell, and a panel with every field Airflow shows for the DAG, run or task. Rendered templates, XCom values, the event log and earlier tries each have their own view.
- **Task logs.** Jump to the first error. Follow a running task. Paths in a traceback map to your local files and open in your editor.
- **DAG code.** The source Airflow is running, with a note on whether it matches your local copy, and the local modules it imports.
- **Schedule view.** Today puts every DAG on one time axis. Week shows, per DAG and per day, whether each scheduled run happened, was late, failed or never started.
- **Variables and connections.** Read them, copy values, and reveal the ones the app hides.
- **Fast start.** The last data is cached, so the app opens at once and refreshes in the background.

## Requirements

- Rust 1.85 or newer, to build it
- Airflow 2.10 (older 2.x may work, with some fields missing). Airflow 3 is not supported
- For MWAA: AWS credentials from your usual login tool
- macOS first. Linux should work. Windows is untested

## Install

```bash
git clone <this repository>
cd airflow-tui
cargo install --path .
```

Or build it in place with `cargo build --release` and run `target/release/airflow-tui`.

## Configuration

Copy [`config.yaml.example`](config.yaml.example) to:

- macOS: `~/Library/Application Support/airflow-tui/config.yaml`
- Linux: `~/.config/airflow-tui/config.yaml`

Only `instances` is required. A small config:

```yaml
instances:
  - name: production
    kind: mwaa
    environment: my-mwaa-env
    region: us-east-1
    production: true
    source:
      dags: ~/work/my-airflow-repo/dags
  - name: local
    kind: airflow
    url: http://localhost:8080
    username: admin
    password_env: AIRFLOW_PASSWORD
```

The order of `instances` is the order of the instance bar. `production: true` shows that instance's name in red.

| Setting | Default | Meaning |
|---|---|---|
| `default_instance` | the first one | Instance to open first |
| `timezone` | `UTC` | `UTC`, `local` or an IANA name. `z` switches between UTC and local |
| `refresh_seconds` | `15` | How often the screen you are looking at refreshes |
| `late_after_minutes` | `10` | A run is late when it starts this long after it was due |
| `vim_mode` | `false` | `h j k l` and friends. `--vim` does the same for one run |
| `editor` | `$VISUAL`, then `$EDITOR` | Opens files inside the app's window |
| `open_command` | `open` or `xdg-open` | Opens a page in your browser with `W` |
| `clipboard_command` | the terminal (OSC 52) | A command that reads text on stdin |
| `hide_tags`, `hide_tags_matching` | none | Tags to keep out of the tag row, by name or by pattern |

### MWAA

The app asks AWS for a web login token, trades it for a session cookie, and then calls Airflow's REST API. It never asks for, stores or renews AWS credentials. It uses the standard AWS chain, or `aws_profile` when you set it.

The session lasts 12 hours and is renewed on its own. If your AWS login has expired, a banner says so. Log in with your usual tool and press `r`.

`airflow-tui --probe NAME` checks one instance and prints what it found.

### Plain Airflow

Basic auth. Write the password with `password:` or read it from an environment variable with `password_env:`.

### Local DAG files

`source.dags` is the folder on your machine that matches Airflow's dags folder. `source.remote_dags` is Airflow's path for it (MWAA default: `/usr/local/airflow/dags`). With both, traceback paths in logs map to your files, and the code view compares the deployed source with your copy. A path that does not exist locally is shown but not underlined. The app never creates files.

### Tags

Tags are Airflow's tags plus your own. Press `T` on a DAG to add or remove local tags. They are saved in `tags.yaml` next to the config file, which you can also edit by hand. Matching ignores case. Tags under `all` apply to every instance; tags under an instance name apply only there.

## Keys

Press `?` on any screen for the full list. Footers show the keys for the screen you are on.

**Everywhere**

| Key | Does |
|---|---|
| `i` | Next instance (`Alt-1` to `Alt-9` jump to one) |
| `r` | Check the selected instance again (on variables and connections, `r` reveals a value) |
| `S` | Startup check, instance by instance |
| `z` | Switch between UTC and local time |
| `W` | Open this page in the Airflow web UI |
| `?` | Help |
| `Esc` or `q` | Back, or quit from the DAG list |

`Alt-1` to `Alt-9` need "Use Option as Meta key" in Terminal.app (Settings, Profiles, Keyboard). `i` works without it.

**DAG list**

| Key | Does |
|---|---|
| `↑` `↓`, `g` `G` | Move, first, last |
| `Enter` | Open the DAG, or show an import error |
| `s` | Schedule view |
| `v` / `c` | Variables / connections |
| `1`-`9`, `0` | Filter to the Nth tag, or clear |
| `#` | List every tag |
| `T` | Edit this DAG's local tags |
| `P` | Hide or show paused DAGs |

**DAG details**

| Key | Does |
|---|---|
| `←` `→` | Move between runs |
| `↑` `↓` | Move between tasks (the top row is the run itself) |
| `Enter` | Open a mapped task's instances |
| `l` | Log of the selected task |
| `c` | Deployed source code |
| `R` / `X` / `E` | Rendered templates / XCom / event log |
| `[` `]` | Earlier or later try |
| `PgUp` `PgDn` | Scroll the panel |
| `s` | Schedule view |

**Task log**

| Key | Does |
|---|---|
| `e` | First error |
| `n` `N` | Next or previous error |
| `f` | Follow a running task |
| `[` `]` | Other tries |
| `Enter` | Open the underlined file at that line |
| `c` | Copy the selected line or block |
| `o` | Open the whole log in your pager (search there) |

**Code**

| Key | Does |
|---|---|
| `↑` `↓` | Scroll |
| `Tab` | Move between the code and the list of local imports |
| `Enter` | Open the selected import |
| `o` | Open the local file in your editor |

**Schedule view**

| Key | Does |
|---|---|
| `Tab` | Today or Week |
| `←` `→` | Today: hours. Week: days |
| `+` `-` | Today: zoom |
| `↑` `↓` | Pick a DAG |
| `t` | Back to today |
| `Enter` | Open that run |

**Variables and connections**

| Key | Does |
|---|---|
| `Enter` | View in full (JSON is formatted) |
| `y` | Copy the value |
| `r` | Reveal a hidden value |
| `Tab` | Switch between variables and connections |

## Limits

- **Read-only.** Version 1 has no trigger, clear, pause, or editing. Use `W` to open the page in Airflow's web UI.
- **No search.** There is no `/` and no typing to filter. Tags use the number keys and a picker. In a log, press `o` and search in your pager.
- **MWAA is reached through the web login only.** Not through `InvokeRestApi`.
- **Connection passwords** are never shown. Airflow's API does not return them.
- **Secrets Manager.** Variables and connections kept in AWS Secrets Manager, or any other secrets backend, do not show up. The API sees only Airflow's database.
- **Variable values arrive in plain text.** The app hides values whose key looks secret (`password`, `token`, `api_key` and so on), but anyone with your Airflow role can read them.
- **Connection extras** are hidden until you reveal them, because Airflow only redacts extras that are valid JSON.
- **Your Airflow role** is only known when Airflow refuses something. The app then tells you.
- **MWAA sessions** last 12 hours. The app renews them. Expired AWS credentials need you to log in again.
- **Logs** are whatever Airflow serves. On MWAA they come through CloudWatch, so very long logs can be slow.
- **Missed runs** are not flagged for DAGs that are paused now, because Airflow does not keep pause history.
- **`W` on MWAA** opens a login link that lands on the home page and expires in about a minute. The app then opens the exact page in a second tab. A second press within 11 hours opens the page directly.

## Roadmap

- **Version 2:** trigger a DAG (with params), clear (rerun) and pause or unpause. Dialogs on a `production: true` instance turn red and ask for `y`.
- **Version 3:** add, edit and delete variables and connections.

Not planned: Airflow 3, backfills, marking runs success or failed.

## Demo

[`demo/`](demo/README.md) runs a local Airflow with 14 days of fake history, and has the scripts that record the images above.
