# airbud

A keyboard-driven terminal app for Apache Airflow. It watches several Airflow instances, such as production and staging on Amazon MWAA, and puts failures, schedules, logs and code a few keys away.

airbud can also pause, clear, trigger and mark DAGs, and edit variables and connections. Every change asks first. On a `production: true` instance, only `y` confirms.

![Tests](https://github.com/corcoran/airbud/actions/workflows/tests.yml/badge.svg)
![Platform](https://img.shields.io/badge/platform-macOS%20%7C%20Linux-lightgrey.svg)

![airbud listing failing DAGs, opening a failing task's log at its first error, searching to a traceback line and opening that file in vi, showing a mapped DAG's task times as bars with one row per instance, then showing the Today and Daily schedule](docs/assets/hero.gif)

## Features

### Failures first, then the cause

Failing DAGs sit at the top of the list, each with its latest error on the line below. A DAG file that fails to import is a row there too, and `Enter` shows its traceback. In the DAG view, a failed task shows its error and traceback in a box under its details. On a mapped task, the box follows the cursor in the instance list. A task log opens at its first error. Paths in a traceback point to your local DAG files, and `Enter` on one opens the file in your editor at that line.

### Every DAG on one time axis

The Schedule tab shows today for every DAG on one timeline: what ran, what failed and what is still expected. Its Daily view shows the last 7 to 28 days, as many as fit. For each DAG and day, it shows whether each scheduled run happened, was late, failed or never started.

### Several instances, with production safety

`i` moves to the next instance and keeps you on the same screen and DAG. `I` lists every instance with its status. An instance with `production: true` shows its name in red. Its dialogs are red, and only `y` confirms a change there.

### Changes that ask first

`p` pauses a DAG, `x` clears a task or run so it runs again, and `t` triggers a run from a form built from the DAG's params. Clear shows the tasks from Airflow's dry run before you confirm. `m` marks a task or run as success or failed, and shows first which tasks Airflow will run again. Variables and connections have add, edit and delete, each with a review of the change. See [Changing DAGs](#changing-dags).

### Made for Amazon MWAA

airbud logs in to MWAA with the web login token and never asks for or stores AWS credentials. `airbud discover` finds your MWAA environments and adds them to your config. `A` runs your login command when your AWS login expires.

### And more

- **Four tabs.** `1 DAGs`, `2 Schedule`, `3 Variables` and `4 Connections` sit in a box at the top. The same box shows the instance, the time zone and how old the data is.
- **DAG list.** Paused DAGs never count as failing. Tags come from Airflow and from a local file, and you step through them with Tab and Shift-Tab. `/` filters the list with a fuzzy search, best match first. `R` shows only the running DAGs.
- **Instances.** An instance with a problem shows as `⚠ name` next to the current one. When the other instance doesn't have the DAG you are on, you land on the nearest screen that exists, and a note says why.
- **DAG details.** Run columns with duration bars sit above a grid of every task in every run. One cell sums up each mapped task. `b` turns each cell into a bar for the time the task waited in the queue and ran. Each mapped instance gets its own row. A panel shows every field Airflow shows for the DAG, run or task, plus a mapped instance's full label. Rendered templates, XCom values, the event log, the docs and earlier tries each have their own view. The docs view shows a DAG's or a task's `doc_md` as formatted Markdown.
- **Task logs.** `/` searches the log, and long lines wrap. Follow a running task, or tail it in your terminal with your own command.
- **DAG code.** The source Airflow is running, with Python highlighting, a note on whether it matches your local copy, and the local modules it imports.
- **Variables and connections.** Read them, copy values, and reveal the ones the app hides.
- **Copy for an LLM.** `Y` copies a short Markdown summary of a DAG or a broken file, to paste into an LLM chat. See [Copy for an LLM](#copy-for-an-llm).
- **Errors page.** A failed load shows a toast that says what failed and why. A load in the regular refresh shows a toast only when it fails two times in a row. A banner shows each failure at once. A slow load says so after 10 seconds. `!` lists every error since airbud started.
- **Fast start.** The last data is cached, so the app opens at once and refreshes in the background. After the DAG list loads, the app also loads the schedule, variables, connections and the DAG under your cursor, so those screens open with data.

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="docs/assets/dag-list.png" alt="DAG list"><br>Broken DAG files and failing DAGs first, each with its latest error on the line below. Then the DAGs that failed in the last 24 hours, then the rest</td>
    <td width="50%"><img src="docs/assets/details.png" alt="DAG details with bars"><br>One column per run, with run durations above. <code>b</code> shows each task's queued and run time as a bar, with one row per mapped instance. The panel shows the picked instance and its full label. From 160 columns, it sits beside the grid</td>
  </tr>
  <tr>
    <td><img src="docs/assets/log.png" alt="Task log"><br>A task log, opened at its first error. Paths into your DAG files are underlined when the file is on your machine</td>
    <td><img src="docs/assets/code.png" alt="DAG code"><br>The source that Airflow runs, a note on whether it matches your local copy, and the local modules it imports</td>
  </tr>
  <tr>
    <td><img src="docs/assets/today.png" alt="Schedule, Today tab"><br>Every DAG on one time axis: what ran, what failed and what is still expected</td>
    <td><img src="docs/assets/week.png" alt="Schedule, Daily tab"><br>The last 7 to 28 days, as many as fit. Did every scheduled run happen, and on time?</td>
  </tr>
  <tr>
    <td><img src="docs/assets/clear.png" alt="Clear dialog on production"><br>Clear on a production instance: a red dialog with the tasks from Airflow's dry run. Only <code>y</code> confirms</td>
    <td><img src="docs/assets/trigger.png" alt="Trigger form"><br>A trigger form built from the DAG's params</td>
  </tr>
  <tr>
    <td><img src="docs/assets/connection-edit.png" alt="Add a connection"><br>Add a connection: pick its type from a list, with a sample extra for that type beside the form</td>
    <td><img src="docs/assets/variables.png" alt="Variables"><br>Variables. Values that look secret stay hidden until you press <code>r</code></td>
  </tr>
</table>

![airbud switching to the production instance, clearing a failed task after Airflow's dry run, marking a failed task success after a preview of what Airflow runs again, and triggering a run with its params](docs/assets/changes.gif)

[`demo/record.sh`](demo/README.md) makes these images. It runs airbud against a throwaway Airflow with fake data.

## Install

### Homebrew (macOS and Linux)

```bash
brew install corcoran/tap/airbud
```

After you install it, Homebrew shows where to copy the example config.

### Prebuilt binaries

The [releases page](https://github.com/corcoran/airbud/releases) has archives for Linux (x86_64, ARM64) and macOS (Intel, Apple Silicon). Each one holds the `airbud` binary, `config.yaml.example`, this README and the changelog. Extract it and copy `airbud` to a folder on your `PATH`, such as `/usr/local/bin`.

The macOS binaries have no Apple signature. If macOS says it can't open `airbud`, remove the quarantine flag that the browser added:

```bash
xattr -d com.apple.quarantine /usr/local/bin/airbud
```

### From source

```bash
git clone https://github.com/corcoran/airbud.git
cd airbud
cargo build --release
sudo cp target/release/airbud /usr/local/bin/
```

`cargo install --path .` also works.

### Requirements

- Airflow 2.10. Older 2.x versions may work, with some fields missing. Airflow 3 is not supported
- For MWAA: AWS credentials from your usual login tool
- macOS first. Linux should work. Windows is not supported
- Rust 1.89 or newer, only to build from source

`airbud --version` shows the version, the commit and the build date.

## Configuration

Copy [`config.yaml.example`](config.yaml.example) to:

- macOS: `~/Library/Application Support/airbud/config.yaml`
- Linux: `~/.config/airbud/config.yaml`

Only `instances` is required. A small config:

```yaml
logins:
  work:
    command: "aws sso login --profile work"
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

The order of `instances` is the order of the instance list and of `Alt-1` to `Alt-9`. `production: true` shows that instance's name in red, and only `y` confirms a change there. With `read_only: true`, airbud changes nothing on that instance.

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
| `logins` | none | Named login commands. `A` runs the instance's login. With one login, every MWAA instance uses it; with more, an instance picks one with `login:` |
| `tail_command` | none | What `t` runs on a running task's log. Every MWAA instance uses it unless it sets its own. See [Tailing a running task](#tailing-a-running-task) |

### MWAA

The app asks AWS for a web login token, trades it for a session cookie, and then calls Airflow's REST API. It never asks for or stores AWS credentials. It may run a login command from config, only when you press `A`, and an instance's `tail_command`, only when you press `t` on a running task's log. It uses the standard AWS chain, or `aws_profile` when you set it.

The session lasts 12 hours and is renewed on its own. If your AWS login has expired, a banner says so. Press `A` to run the instance's login command, or log in with your usual tool and press `r`.

`A` pauses the app and runs the command with `sh -c` in your terminal. When it succeeds, every instance with the same login is checked again. When it fails, its output stays on screen until you press Enter.

`airbud --probe NAME` checks one instance and prints what it found.

#### Finding your MWAA environments

`airbud discover` looks through your AWS profiles for MWAA environments, shows a numbered list, and adds the ones you pick to `config.yaml`. Your comments and layout stay as they are. A new config file lists every setting, commented out with its default, and turns on your machine's time zone. Afterwards it shows what it wrote and where the file is, so you can edit it by hand.

- `--profile NAME` scans only that profile. Repeat it for more. By default every profile is scanned.
- `--region NAME` also scans that region in every profile. Repeat it for more.
- `--print` shows the entries without asking or writing anything.

Without a config file, and when stdin is a terminal, `airbud` asks "No config yet. Look for your MWAA environments now?" and runs the same search. An environment already in your config is not offered again.

An entry gets no `aws_profile` when the `default` profile found it and `AWS_PROFILE` is unset or `default`. Otherwise it gets `aws_profile: default` if `default` found it, else the first profile in file order that did.

Each profile uses only its own credentials from the AWS files. Exported keys such as `AWS_ACCESS_KEY_ID` are used only when the files name no profile. `AWS_REGION` and `AWS_DEFAULT_REGION` override each profile's own region, as in the AWS CLI.

It needs the IAM permissions `airflow:ListEnvironments` and `airflow:GetEnvironment`.

### Plain Airflow

Basic auth. Write the password with `password:` or read it from an environment variable with `password_env:`.

### Local DAG files

`source.dags` is the folder on your machine that matches Airflow's dags folder. `source.remote_dags` is Airflow's path for it (MWAA default: `/usr/local/airflow/dags`). With both, traceback paths in logs map to your files, and the code view compares the deployed source with your copy. A path that does not exist locally is shown but not underlined. The app never creates files.

### Watching a running task

Follow is on when you open the log of a task that hasn't ended, including one still waiting to start. It loads the log again every two seconds, so new lines show as soon as Airflow can read them, and the cursor stays on the last line. It stops when the task ends.

On MWAA, Airflow reads a running task's log from CloudWatch. Only when that fails does it try the worker, which the web server cannot reach, so `Could not read served logs` means the CloudWatch read failed too. A band at the top of the log then says why: the task hasn't started, it hasn't written its log yet, or the error code AWS gave.

### Tailing a running task

`t` runs your own tail command on a running task's log, in this terminal, with the task's values filled in. It gives you the raw stream from the source, shaped your way: filter it, color it, start further back, or use another tool. Set it with `tail_command`. `^C` brings you back, and the log loads again.

At the top of the config, every MWAA instance uses it:

```yaml
tail_command: "aws logs tail airflow-{environment}-Task --log-stream-names {log_path} --follow --since {start} --region {region}"
instances:
  - name: production
    kind: mwaa
    environment: my-mwaa-env
    region: us-east-1
```

An instance can set its own `tail_command` in place of that one. Plain Airflow instances always set their own, since `{environment}` and `{region}` work only on MWAA instances.

| Placeholder | Value |
|---|---|
| `{dag_id}` `{run_id}` `{task_id}` | The task instance on screen |
| `{try}` | The try on screen |
| `{map_index}` | The map index, `-1` when the task is not mapped |
| `{hostname}` | The worker Airflow recorded for the task instance |
| `{log_path}` | The task's log path, such as `dag_id=d/run_id=r/task_id=t/attempt=1.log`. On MWAA it is the CloudWatch log stream |
| `{start}` | When the task instance started, in UTC, such as `2026-12-01T20:30:05Z` |
| `{environment}` `{region}` | The MWAA instance's settings. MWAA only |

How the command is built:

- It runs with `sh -c`, so pipes work: end it with `| grep --line-buffered ERROR` to see only errors. With `aws_profile` set, it also gets `AWS_PROFILE`.
- Each placeholder becomes its value in single quotes. Write placeholders bare: `{log_path}`, not `"{log_path}"`. Inside other quotes, airbud's quotes become part of the text.
- Write `{{` and `}}` for literal braces.
- A value may hold only letters, digits and `_ . ~ : + = / -`, and may not start with `-` or `~`. A host name may hold only letters, digits, `.`, `_` and `-`. If a value has anything else, `t` shows a toast and runs nothing. Airflow's default rules for DAG, task and run IDs already keep to these characters.
- `t` works on the newest try of a task that is running or deferred.
- When the command fails for a reason other than `^C`, its output stays on screen until you press Enter.

Other setups use their own tools:

- **Workers you can reach with ssh:** `ssh {hostname} tail -f /opt/airflow/logs/{log_path}`. airbud starts ssh on your machine. ssh logs in to the worker that ran the task, runs `tail -f` there, and shows its output here. Change `/opt/airflow/logs` to your workers' log folder. ssh hands the words after the host name to the worker's shell, which reads them again without airbud's quotes. Because every value is plain, both shells read it the same way.
- **Kubernetes executor:** `kubectl -n airflow logs -f {hostname}`. There the host name is the task's pod name.

You cannot ssh into MWAA workers, so on MWAA use `aws logs tail`. Your AWS role needs read access to the task log group.

### Tags

Tags are Airflow's tags plus your own. Press `T` on a DAG to add or remove local tags. They are saved in `tags.yaml` next to the config file, which you can also edit by hand. Matching ignores case. Tags under `all` apply to every instance. Tags under an instance name apply only there.

## Changing DAGs

Every change opens a dialog first. On a `production: true` instance the dialog is red and only `y` confirms. Another key cancels. If that key isn't `Esc`, a toast says that only `y` confirms. `read_only: true` hides every change.

- **Pause.** `p` on the DAG list or the DAG view pauses or unpauses the DAG.
- **Clear.** `x` on the DAG view clears the task or run under the cursor, so it runs again. On a task, `1` clears the task and `2` clears it and everything downstream. On the run row, `1` clears the failed tasks and `2` clears every task. Airflow's dry run lists the tasks before you confirm.
- **Mark.** `m` on the DAG view marks the task or run under the cursor. `1` marks it success and `2` marks it failed. On a task, the preview lists the tasks Airflow will run again, and the failed tasks in other DAGs that a link leads to. On a mapped task, press `Tab` to pick an instance first. On the run row, the preview lists the tasks that change state. A task that links to another DAG opens nothing. Press `W` to use the web UI for it. On production, only `y` confirms.
- **Trigger.** `t` on the DAG list or the DAG view opens a form with the DAG's params. Keys that no param declares go on the other conf line, as a JSON object. A DAG with no params gets one conf line. A list of text or numbers takes comma-separated items, such as `PJM, ERCOT`. Edit other lists and objects with `^E`. Leave the logical date empty for now, or type `YYYY-MM-DD HH:MM` in the time zone `z` shows. `^E` opens the whole conf as JSON in your editor (`editor` in the config, then `$VISUAL`, `$EDITOR`, `vi`). On production, ⏎ shows everything that will be sent, and `y` sends it.

## Keys

The screen is a stack of boxes. The top box has the tabs, the instance and the time zone. While there are errors you have not seen, it also shows how many, as "2 errors". An error in the regular refresh leaves that count once the load works again, and `!` still lists it. The big box holds the screen. The Keys box at the bottom lists this screen's keys first, then a divider, then the keys that work everywhere. When the keys do not fit, `I` goes first, then the screen's least important keys, from the end of its list. `?` and the way back (`Esc`, or `q` on a tab) always stay.

Press `?` for the full list for the screen you are on, then the keys that work everywhere.

`^` means Control: `^E` is Control and E.

**Everywhere on a tab** (DAGs, Schedule, Variables, Connections)

| Key | Does |
|---|---|
| `1`-`4` | Go to DAGs, Schedule, Variables or Connections |
| `i` | Next instance (`Alt-1` to `Alt-9` jump to one) |
| `I` | List every instance and pick one |
| `A` | Log in: run the instance's login command |
| `!` | Show the errors since airbud started |
| `z` | Switch between UTC and local time |
| `?` | Help |
| `q` | Quit |

**Everywhere on a screen you opened from a tab** (DAG view, log, code, a variable or a connection)

| Key | Does |
|---|---|
| `Esc` | Back one screen (`q` does too) |
| `i` / `I` | Next instance / instance list |
| `A` | Log in: run the instance's login command |
| `!` | Show the errors since airbud started |
| `z` | Switch between UTC and local time |
| `W` | Open this page in the Airflow web UI |
| `?` | Help |

`Alt-1` to `Alt-9` need "Use Option as Meta key" in Terminal.app (Settings, Profiles, Keyboard). `i` works without it.

The tabs do not take `1`-`4` on a screen you opened from a tab. Press `Esc` first. Each tab keeps its place while you are on another one. `Esc` on Schedule, Variables or Connections goes to DAGs. On DAGs it clears a search first, then a tag filter, and then quits.

**DAGs tab**

| Key | Does |
|---|---|
| `Enter` | Open the DAG, or show an import error |
| `p` | Pause or unpause the DAG |
| `t` | Trigger a run of the DAG |
| `/` | Filter DAGs by name (fuzzy) or by words in the description, best match first. `Enter` keeps it, `Esc` clears |
| `W` | Open this page in the Airflow web UI |
| `↑` `↓` | Move (`PgUp` `PgDn` page, `gg` `G` first or last) |
| `Tab` / `Shift-Tab` | Filter to the next or previous tag. "all" is the first stop |
| `#` | List every tag, and pick one with `Enter` |
| `Y` | Copy a summary of the DAG, or the import error, for an LLM |
| `T` | Edit this DAG's local tags |
| `P` | Hide or show paused DAGs |
| `R` | Show only running DAGs, or all of them |
| `r` | Check the selected instance again |
| `S` | Show or hide the startup check |

**DAG view**

| Key | Does |
|---|---|
| `L` | Log of the selected task |
| `x` | Clear the task or run so it runs again |
| `m` | Mark the task or run as success or failed |
| `p` | Pause or unpause the DAG |
| `t` | Trigger a run of the DAG |
| `←` `→` | Move between runs |
| `↑` `↓` | Move between tasks (the top row is the run itself) |
| `b` | Show each task's queued and run time as a bar (`b` again for squares) |
| `c` | Deployed source code |
| `Y` | Copy a summary of this DAG for an LLM |
| `R` / `X` / `E` | Rendered templates / XCom / event log |
| `D` | Docs of the selected task, or of the DAG when the task has none |
| `[` `]` | Earlier or later try |
| `Tab` | Move to the next box: the details, then the error box (`Shift-Tab` goes back, `Esc` returns to the grid). The box with focus has a cyan border and scrolls with the arrows. On a mapped task, the arrows move through its instances, and `Enter` shows the one you pick in the details until you go back to the grid |
| `PgUp` `PgDn` | Scroll the details box |

**Task log**

| Key | Does |
|---|---|
| `/` | Search the log. `n` `N` step through matches; `Esc` clears |
| `n` `N` | Next or previous match, or error when no search is on. Wraps at the ends |
| `[` `]` | Other tries |
| `f` | Follow the log. On until the task ends |
| `t` | Tail a running task with the instance's `tail_command` |
| `w` | Wrap long lines (on by default) |
| `Enter` | Open the underlined file at that line |
| `c` | Copy the selected line |
| `o` | Open the whole log in your pager |
| `↑` `↓` | Scroll (`PgUp` `PgDn` page, `gg` `G` top or end) |

**Code**

| Key | Does |
|---|---|
| `↑` `↓` | Scroll (`PgUp` `PgDn` page, `gg` `G` top or end) |
| `Tab` | Move between the source and the list of local imports |
| `Enter` | Open the selected import |
| `o` | Open the local file in your editor |

**Schedule tab**

The row under the title is `Today · Daily`. `Tab` and `Shift-Tab` switch between them.

| Key | Does |
|---|---|
| `←` `→` | Today: hours. Daily: days |
| `W` | Open this page in the Airflow web UI |
| `+` `-` | Today: zoom |
| `t` | Back to today |
| `Enter` | Today: open the latest or running run of that DAG. Daily: open the run on that day |
| `↑` `↓` | Pick a DAG |
| `Esc` | Back to the DAGs tab |

**Variables and Connections tabs**

| Key | Does |
|---|---|
| `Enter` | View in full (JSON is formatted) |
| `W` | Open this page in the Airflow web UI |
| `↑` `↓` | Move (`PgUp` `PgDn` page, `gg` `G` first or last) |
| `r` | Variables: reveal the selected value |
| `y` | Variables: copy the value |
| `a` | Add a variable or a connection |
| `e` | Edit the selected variable or connection |
| `d` | Delete the selected variable or connection |
| `Esc` | Back to the DAGs tab |

Inside a variable or a connection, `↑` `↓` scroll and `r` reveals hidden values. In a variable, `y` copies the value. In both, `e` edits it and `d` deletes it.

In the add and edit dialog:

| Key | Does |
|---|---|
| `Tab` `Shift-Tab` | Next or previous field. A variable has key, value and description. A connection has id, type, host, schema, login, password, port, description and extra |
| `Enter` | In the value or extra box, a new line. In a connection's type field, open the list of types. In any other field, open the review |
| `^S` | Open the review |
| `^T` | Insert a sample extra for the picked type. The extra must be empty |
| `^E` | Edit the value, or a connection's extra, in your editor |
| `^R` | Show a hidden value, or a connection's hidden extra |
| `^U` | Empty the field |
| `Esc` | Cancel |

A connection's type is picked from a list. The list holds the types Airflow 2.10.1 ships with, plus any type already used on the instance. From 110 columns a panel beside the form shows the sample extra. The sample holds the web UI's example values, and any key you leave in it is saved.

The review shows what will change. On a `production: true` instance only `y` saves, and any other key goes back to the form. If that key isn't `Esc`, a toast says so. On other instances `y` or `Enter` saves and `Esc` goes back.

The variable delete dialog shows the key, the description and the first lines of the value. The connection delete dialog shows the id, the type, the host and the login. On a `production: true` instance only `y` deletes, and any other key cancels. If that key isn't `Esc`, a toast says so. The exception is `^R` in a variable's dialog, which shows a hidden value. On other instances `y` or `Enter` deletes, `Esc` cancels and other keys do nothing.

`^D` and `^U` move half as far as `PgDn` and `PgUp`, wherever those work.

With `vim_mode`, `h j k l` also move.

## Copy for an LLM

`Y` on a DAG, a broken file or the DAG details page copies a short Markdown summary and shows `Copied N KB about NAME`. Paste it into an LLM chat. The copy goes through `clipboard_command`, or the terminal when that is not set. Terminal.app ignores the terminal's copy request, so set `clipboard_command: pbcopy` there.

The summary has:

- the DAG's schedule, tags, tasks and recent runs, with the failed task of each failed run, and the error of the newest failure and of up to 5 other failed runs
- the newest failure: its log cut down to the error block, with traceback frames from libraries left out
- the DAG file's full path (your home folder is written `~`), and the local modules it imports
- the variables and connections your local DAG files read, each marked found or not, with the file and line of its first read
- the latest events
- for a broken file, its import error

It never has the text of your DAG files or the modules they import. It names them, so the LLM can open them. A traceback keeps the one line of code each of its frames points at. It never lists values from Airflow's variable or connection lists, and never reads XCom. Rendered templates and logs can still show values they used, as the Airflow UI does. Passwords, tokens and keys that match common patterns are replaced in logs, errors, rendered fields, run configuration and event details. Other secrets in free text are not caught, so read the summary before you paste it. The summary stays under 32 KB.

## Limits

- **Changes.** `p` pauses or unpauses a DAG, `t` triggers a run, and `x` clears a task or run so it runs again. `m` marks a task or run as success or failed. `a`, `e` and `d` on Variables and Connections add, edit and delete a variable or a connection. `read_only: true` hides every change. Use `W` to open the page in Airflow's web UI for anything else.
- **`m` knows tasks by operator name.** It refuses a task whose operator is named `ExternalTaskMarker` or `SubDagOperator`. It also refuses the run row of a DAG that has a `SubDagOperator` task. It does not detect a subclass or a custom operator name. Marking such a task can change tasks in other DAGs that the dialog did not list.
- **A mark can change mapped instances it doesn't show.** Before it marks, Airflow can add or remove instances of a mapped task. The dialog doesn't show how many instances a mapped task has after that.
- **Bars show the latest try.** A task that retried shows the time of its last try only. A task that you clear and then mark before it runs again keeps the times of its earlier try, and its bar shows that earlier time.
- **Editing a value with `^E`.** The value sits in a private file while your editor is open. Your editor may keep its own copies.
- **A secrets backend wins.** A variable or connection kept in a secrets backend wins over one edited here.
- **Connection passwords** are never shown, because Airflow's API does not return them. You can set a new one here, but not clear one. Use `W` to clear it.
- **Hidden values in a connection's extra** show as `***`. You can't save the extra while it still holds them. Type the real values, or use `W` to change it in Airflow's web UI.
- **Search is on two screens.** `/` filters the DAG list and searches the open log. Other screens have no search, and `#` is a list you move through.
- **MWAA is reached through the web login only.** Not through `InvokeRestApi`.
- **Secrets Manager.** Variables and connections kept in AWS Secrets Manager, or any other secrets backend, do not show up. The API sees only Airflow's database.
- **Variable values arrive in plain text.** The app hides values whose key looks secret (`password`, `token`, `api_key` and so on), but anyone with your Airflow role can read them.
- **Connection extras** are hidden until you reveal them, because Airflow only redacts extras that are valid JSON.
- **Your Airflow role** is only known when Airflow refuses something. The app then tells you.
- **MWAA sessions** last 12 hours. The app renews them. Expired AWS credentials need you to log in again.
- **Logs** are whatever Airflow serves. On MWAA they come through CloudWatch, so very long logs can be slow.
- **Missed runs** are not flagged for DAGs that are paused now, because Airflow does not keep pause history. Days before a DAG's first run don't count as missed.
- **`W` on MWAA** opens a login link that lands on the home page and expires in about a minute. The app then opens the exact page in a second tab. A second press within 11 hours opens the page directly.

## Roadmap

[PLAN.md](PLAN.md) lists the planned work. Not planned: backfills.

## Development

Build with `cargo build`. CI runs these checks on every push to `main` and every pull request. Run them before you commit:

```bash
cargo fmt --check
cargo clippy --all-targets --features e2e -- -D warnings
cargo test --features e2e
cargo test
```

[`demo/`](demo/README.md) runs a local Airflow with 14 days of fake history. Its scripts record the images in this README and help you check changes to the screen.

Every commit subject starts with a type, such as `feat:`, `fix:` or `docs:`. [`CLAUDE.md`](CLAUDE.md#commits) lists the types. The `feat` and `fix` commits since the last release decide the next version.

`scripts/release.sh` makes a release. It suggests the next version and opens the new [CHANGELOG](CHANGELOG.md) section in your editor. Then it runs the checks, commits and tags, and it asks before each push. The tag starts the Release workflow. That workflow builds the four archives and makes a draft release, which you review and publish.

## License

MIT. See [LICENSE](LICENSE).
