# Security policy

airbud is a terminal client for Apache Airflow. It runs on your computer with your Airflow login. It can change DAGs, variables and connections, sometimes on production.

## Supported versions

Only the latest release gets security fixes. Before you report an issue, check that it still happens on the [latest release](https://github.com/corcoran/airbud/releases/latest).

| Version | Supported |
|---|---|
| Latest release | Yes |
| Older releases | No |

## Reporting a vulnerability

**Do not report a vulnerability in a public issue, pull request or discussion.** That shows the flaw to everyone before a fix is available.

Use GitHub's private reporting:

1. Open the [Security tab](https://github.com/corcoran/airbud/security) of this repository.
2. Click **Report a vulnerability**.
3. Give the output of `airbud --version`, your operating system, the kind of instance (MWAA or plain Airflow), the steps to reproduce the issue, and its impact.

Only you and the maintainer can see the report.

**Remove secrets before you send anything.** Debug logs, screenshots, config files and `Y` summaries can contain passwords, tokens, hostnames or data from your DAGs. If you can, reproduce the issue on a local Airflow. The [demo](demo/README.md) sets one up with Docker.

### What to expect

One person maintains airbud in their spare time, so there is no fixed response time. The maintainer will:

- confirm that they have read the report
- tell you if it is in scope and how severe it is
- fix a confirmed issue in a new release
- publish an advisory after users have had time to update, with credit to you if you want it

## Scope

In scope:

- **Unwanted changes.** airbud changes something on a `read_only: true` instance or skips the confirmation on a `production: true` instance. It changes a different target from the one in the dialog. It sends a request that its allow-list should refuse.
- **Leaked credentials.** A password, MWAA login token or session cookie goes to the wrong host, or appears in the debug log, on the errors page or in the cache. A value that airbud should hide shows before you press `r`.
- **Exposed local files.** Other users on the same computer can read the cache, the debug log or the temporary files that airbud opens in your editor.
- **Unsafe data from Airflow.** A DAG name, log line, traceback or variable value makes airbud run a command, open a file it should not, or send escape codes to your terminal.
- **Releases.** A flaw in the build or release workflows lets someone change the published archives or the Homebrew formula.

Out of scope:

- Attacks that need control of your computer, your user account or your airbud config. The config can name commands to run, such as `tail_command` and the login commands, so treat it like a shell script.
- Anything your Airflow role already allows. `read_only` and the confirmation dialogs protect against mistakes. Airflow decides what your account can do.
- Variable values that people with your Airflow role can read. airbud hides a value when its key looks secret, but Airflow sends all values as plain text.
- A secret in free text that the `Y` summary does not catch. It replaces only common patterns, so read the summary before you paste it. A secret that matches a supported pattern and still gets through is in scope.
- An `http://` instance URL. Use `https://` for any Airflow that is not on your own computer.
- The demo Airflow in `demo/`. It is for local tests only.
- Flaws in Airflow, Amazon MWAA or a dependency that do not affect airbud. Report those to their own projects.
