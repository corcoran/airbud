# Changelog

All notable changes to airbud will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

---

## [0.2.2] - 2026-12-26

### 🐛 Bug Fixes

- Use the time zone rules on your computer
- Load a screen you open before the rest of the DAG history

---

## [0.2.1] - 2026-12-09

### ✨ New Features

- Show the Kona ANSI splash and slide it down off the screen
- Add the show_splash setting
- Parse DOS ANSI art into a grid of colored cells

---

## [0.2.0] - 2026-12-07

### ✨ New Features

- Hide write keys and show view only when the Airflow role can only view

### 🐛 Bug Fixes

- Keep a refused variable or connection list off the errors page

---

## [0.1.1] - 2026-12-06

### 🐛 Bug Fixes

- Drop the AWS SDK's older TLS stack and a yanked crate version
- Keep the debug log and cache private, and strip escape codes from probe output
- Keep the quit warning on screen while a write is going, even when another toast lands

---

## [0.1.0] - 2026-12-06

### ✨ New Features

- Watch several Airflow instances, such as production and staging on Amazon MWAA. `i` goes to the next instance and keeps you on the same screen and DAG. `I` lists every instance with its status
- The DAG list shows broken DAG files and failing DAGs first, each with its latest error on the line below. `/` filters the list with a fuzzy search, and Tab steps through the tags
- `R` on the DAG list shows only the running DAGs, and the title then ends in `running only`. A DAG counts as running when one of its last 10 runs is in the `running` state. When nothing runs, the list says so
- The DAG view has one column per run and one row per task, with the run durations above. A panel shows every field of the selected run or task. Rendered templates, XCom values, the event log and earlier tries each have their own view
- On the DAG view, a failed task shows its error and traceback in a box under its details. Library frames fold into one line, so your own DAG code stands out. On a mapped task, the box follows the cursor in the instance list. `Tab` and `Shift-Tab` move between the grid, the details and the error box, and the box with focus scrolls with the arrows
- A task log opens at its first error. `/` searches it, `f` follows a running task, and `t` runs your own tail command. Paths in a traceback point to your local DAG files, and `Enter` opens one in your editor at that line
- The code view shows the source that Airflow runs, with Python highlighting. It says whether that source matches your local copy, and it lists the local modules the DAG imports
- The Schedule tab puts every DAG on one time axis for today. Its Daily view shows, for each DAG and day, whether each scheduled run happened, was late, failed or never started
- `p` pauses a DAG, `x` clears a task or run so it runs again, and `t` triggers a run. Every change opens a dialog first. Clear lists the tasks from Airflow's dry run, and trigger opens a form with the DAG's params
- `b` on the DAG view shows each task's time as a bar in its state color. `░` is the time the task waited in the queue, and the solid part is the time it ran. Each mapped instance gets its own row, and the panel shows its full label
- `m` marks a task, one mapped instance or a run as success or failed. A preview shows first which tasks Airflow will run again, and which failed tasks in other DAGs a link leads to
- `a`, `e` and `d` add, edit and delete variables and connections. A review shows each change before airbud saves it. Values that look secret stay hidden until you press `r`
- On an instance with `production: true`, the name is red and only `y` confirms a change. Another key cancels, and a toast says that only `y` confirms. An instance with `read_only: true` hides every change
- `Y` copies a Markdown summary of a DAG or a broken file to paste into an LLM chat. Passwords, tokens and keys that match common patterns are replaced
- On MWAA, airbud logs in with the web login token. It never asks for or stores AWS credentials. `airbud discover` finds your MWAA environments and adds them to the config, and `A` runs your login command
- A toast says what failed and why. `!` lists every error since airbud started
- The last data is cached, so airbud opens at once and refreshes in the background
- `airbud --version` shows the commit and the build date
- When you move or zoom the Today view, a `Loading runs…` toast stays up until the runs for the new window arrive
- `D` on the DAG view shows the docs of the selected task, or of the DAG, as formatted Markdown. The `DAG docs` and `Task docs` rows in the panel show the first line
- The trigger form shows each param's default under its description, and the name of the focused param is highlighted. A list of text or numbers takes comma-separated items, such as `PJM, ERCOT`
- The panel lists each DAG param with its default, one per line
- The errors page names each request, such as `weather_daily runs query`, and each reason starts with a capital letter

### 🐛 Bug Fixes

- In the trigger form, a long value pushed every hint and description to the right. The value column now has a fixed width, and a long value scrolls inside it
- In the trigger form, a long description wrapped back to the left edge. It now wraps under the hint column, and the form is up to 115 columns wide
- The errors page cut instance names at 16 columns. It now fits names up to 32 columns when the page has room
- When you zoomed the Today view in to 5-minute cells, it showed only the last few runs of a DAG that runs every 5 or 10 minutes. The reload asked for every run since the earliest day you moved back to, which could take minutes on MWAA. airbud now loads only the window on screen, and it keeps the DAG's zoomed-out row until its runs arrive
- A refresh that failed once raised a toast at once, even when the next refresh worked. A DNS lookup that failed for a moment was enough. The DAG list, import errors, recent runs, 24 h failures and the newest runs on the DAG view now toast only when they fail twice in a row. Each one toasts once until it works again, and not within five minutes of its last toast. The banner still shows the first failure, and `!` still lists every one. A failed older page of runs still toasts at once
- The header kept counting an error from the regular refresh until you opened `!`, even after the load worked again. The count now leaves out that error once the load works. `!` still lists it
- Debug log lines had no time, and a network error lost its cause. Each line now starts with its UTC time to the millisecond. A network error keeps its cause, such as `Connection refused`. A failed MWAA login names its reason, such as `Your AWS credentials have expired`. Lines from two threads no longer mix together

---
