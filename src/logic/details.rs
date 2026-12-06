//! The text of the details panel and its overlays: label and value pairs for
//! the DAG, a run and a task instance, and the helpers the overlays share.

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde_json::Value;

use crate::airflow::types::{
    Dag, DagDetails, DagRun, EventLog, RunState, ScheduleInterval, Task, TaskInstance, TiState,
};
use crate::logic::format::{schedule_short, short_duration};
use crate::logic::grid::{overall_state, run_duration};
use crate::logic::schedule::parse_zone;
use crate::logic::secrets::should_hide;
use crate::logic::today::Zone;

pub type Fields = Vec<(String, String)>;

/// Shown where Airflow's UI has a value the REST API does not return.
pub const NOT_IN_API: &str = "— (not available from the API)";

/// `zone` is the zone the DAG fires in, from `zone_of`.
pub fn dag_fields(
    d: &DagDetails,
    runs: &[DagRun],
    tasks: &[Task],
    zone: &Zone,
    tz: Tz,
    now: DateTime<Utc>,
) -> Fields {
    let dag = &d.dag;
    let mut f = Fields::new();
    let mut add = |label: &str, value: String| f.push((label.to_string(), value));

    add("Runs shown", runs.len().to_string());
    add(
        "Runs by state",
        state_counts(runs.iter().map(|r| r.state.as_str())),
    );
    add(
        "First run started",
        when(runs.iter().filter_map(|r| r.start_date).min(), tz),
    );
    add(
        "Last run started",
        when(runs.iter().filter_map(|r| r.start_date).max(), tz),
    );
    let durations: Vec<f64> = runs.iter().filter_map(|r| run_duration(r, now)).collect();
    add("Max / Mean / Min run duration", duration_spread(&durations));

    add("DAG ID", dag.dag_id.clone());
    add(
        "Display name",
        dag.dag_display_name
            .clone()
            .unwrap_or_else(|| dag.dag_id.clone()),
    );
    add("Description", text(dag.description.as_deref()));
    add("Owners", list(&dag.owners));
    let tags: Vec<String> = dag.tags.iter().map(|t| t.name.clone()).collect();
    add("Tags", list(&tags));
    add("Schedule", schedule(dag));
    add("Is paused", yes_no(Some(dag.is_paused)));
    add("Is active", yes_no(dag.is_active));
    add("Next run", when(dag.next_dagrun, tz));
    add("Next run after", when(dag.next_dagrun_create_after, tz));
    add(
        "Next data interval",
        format!(
            "{} → {}",
            when(dag.next_dagrun_data_interval_start, tz),
            when(dag.next_dagrun_data_interval_end, tz)
        ),
    );
    add("Timezone", timezone(d, zone));
    add("Catchup", yes_no(d.catchup));
    add("Start date", when(d.start_date, tz));
    add("End date", when(d.end_date, tz));
    add("Max active runs", number(dag.max_active_runs));
    add("Max active tasks", number(dag.max_active_tasks));
    add(
        "Max consecutive failed runs",
        number(dag.max_consecutive_failed_dag_runs),
    );
    add(
        "Has task concurrency limits",
        yes_no(d.has_task_concurrency_limits),
    );
    add("Has import errors", yes_no(dag.has_import_errors));
    add("Is paused upon creation", yes_no(d.is_paused_upon_creation));
    add("Last parsed", when(dag.last_parsed_time, tz));
    add("Last expired", when(d.last_expired, tz));
    add("File location", dag.fileloc.clone());
    add(
        "Template search path",
        d.template_searchpath
            .as_ref()
            .map_or_else(|| "—".into(), |p| list(p)),
    );
    add(
        "Render templates as native objects",
        yes_no(d.render_template_as_native_obj),
    );
    add(
        "Run timeout",
        d.dag_run_timeout
            .as_ref()
            .map_or_else(|| "—".into(), compact),
    );
    add(
        "Params",
        if d.params.is_empty() {
            "—".into()
        } else {
            param_defaults(&d.params)
        },
    );
    add(
        "Dataset conditions",
        d.dataset_expression
            .as_ref()
            .map_or_else(|| "—".into(), compact),
    );
    add("Total tasks", tasks.len().to_string());
    add("Tasks by operator", operator_counts(tasks));
    add("DAG docs", docs(d.doc_md.as_deref()));
    f
}

pub fn run_fields(r: &DagRun, tz: Tz, now: DateTime<Utc>) -> Fields {
    let going = matches!(r.state, RunState::Running | RunState::Queued) && r.end_date.is_none();
    let duration = run_duration(r, now).map_or_else(
        || "—".to_string(),
        |d| {
            if going {
                format!("{} so far", short_duration(d))
            } else {
                short_duration(d)
            }
        },
    );
    let conf = r
        .conf
        .as_ref()
        .filter(|c| !c.is_null() && c.as_object().is_none_or(|o| !o.is_empty()));
    vec![
        ("Status".into(), r.state.as_str().to_string()),
        ("Run ID".into(), r.dag_run_id.clone()),
        ("Run type".into(), r.run_type.clone()),
        ("Duration".into(), duration),
        ("Started".into(), when(r.start_date, tz)),
        ("Ended".into(), when(r.end_date, tz)),
        ("Queued at".into(), NOT_IN_API.into()),
        ("Logical date".into(), when(r.logical_date, tz)),
        (
            "Data interval start".into(),
            when(r.data_interval_start, tz),
        ),
        ("Data interval end".into(), when(r.data_interval_end, tz)),
        (
            "Last scheduling decision".into(),
            when(r.last_scheduling_decision, tz),
        ),
        ("Externally triggered".into(), yes_no(r.external_trigger)),
        (
            "Run config".into(),
            conf.map_or_else(|| "—".into(), |c| compact(&mask(c))),
        ),
        ("Notes".into(), text(r.note.as_deref())),
    ]
}

pub fn ti_fields(ti: &TaskInstance, task: &Task, tz: Tz, now: DateTime<Utc>) -> Fields {
    let secs = ti.duration.or_else(|| {
        let end = ti
            .end_date
            .or_else(|| (ti.state == TiState::Running).then_some(now))?;
        Some((end - ti.start_date?).num_milliseconds().max(0) as f64 / 1000.0)
    });
    let mut f: Fields = vec![
        ("Task".into(), task_name(task, &ti.task_id)),
        (
            "Status".into(),
            ti.state.as_str().unwrap_or("none").to_string(),
        ),
        (
            "Operator".into(),
            text(ti.operator.as_deref().or(task.operator_name.as_deref())),
        ),
        ("Try number".into(), ti.try_number.to_string()),
        ("Max tries".into(), number(ti.max_tries.map(i64::from))),
        (
            "Duration".into(),
            secs.map_or_else(|| "—".into(), short_duration),
        ),
        ("Started".into(), when(ti.start_date, tz)),
        ("Ended".into(), when(ti.end_date, tz)),
        ("Hostname".into(), text(ti.hostname.as_deref())),
        ("PID".into(), number(ti.pid)),
        ("Unix name".into(), text(ti.unixname.as_deref())),
        ("Run ID".into(), ti.dag_run_id.clone()),
        (
            "Map index".into(),
            if ti.map_index >= 0 {
                ti.map_index.to_string()
            } else {
                "—".into()
            },
        ),
        (
            "Rendered map index".into(),
            text(ti.rendered_map_index.as_deref()),
        ),
        ("Trigger rule".into(), text(task.trigger_rule.as_deref())),
        ("Pool".into(), text(ti.pool.as_deref())),
        ("Pool slots".into(), number(ti.pool_slots)),
        ("Queue".into(), text(ti.queue.as_deref())),
        ("Priority weight".into(), number(ti.priority_weight)),
        (
            "Executor".into(),
            ti.executor
                .clone()
                .filter(|e| !e.is_empty())
                .unwrap_or_else(|| "<default>".into()),
        ),
        (
            "Executor config".into(),
            mask_json_text(&text(ti.executor_config.as_deref())),
        ),
        ("Notes".into(), text(ti.note.as_deref())),
    ];
    if let Some(trigger) = ti.trigger.as_ref().filter(|t| !t.is_null()) {
        f.push(("Trigger class".into(), json_field(trigger, "classpath")));
        f.push(("Trigger ID".into(), json_field(trigger, "id")));
        f.push((
            "Trigger created".into(),
            json_time(trigger, "created_date", tz),
        ));
    }
    if let Some(job) = ti.triggerer_job.as_ref().filter(|t| !t.is_null()) {
        f.push(("Triggerer host".into(), json_field(job, "hostname")));
        f.push((
            "Triggerer heartbeat".into(),
            json_time(job, "latest_heartbeat", tz),
        ));
    }
    f.push(("Task docs".into(), docs(task.doc_md.as_deref())));
    f
}

/// What the panel shows for a mapped task's cell before one instance is picked.
pub fn mapped_fields(task: &Task, tis: &[&TaskInstance]) -> Fields {
    let states: Vec<TiState> = tis.iter().map(|t| t.state.clone()).collect();
    vec![
        ("Task".into(), task_name(task, &task.task_id)),
        ("Mapped instances".into(), tis.len().to_string()),
        (
            "By state".into(),
            state_counts(tis.iter().map(|t| t.state.as_str().unwrap_or("none"))),
        ),
        (
            "Overall status".into(),
            overall_state(&states)
                .as_str()
                .unwrap_or("none")
                .to_string(),
        ),
        ("Operator".into(), text(task.operator_name.as_deref())),
        ("Trigger rule".into(), text(task.trigger_rule.as_deref())),
        ("Task docs".into(), docs(task.doc_md.as_deref())),
    ]
}

/// When, task, run, map index, try, event, user and details of each event.
pub fn event_rows(events: &[EventLog], tz: Tz) -> Vec<[String; 8]> {
    events
        .iter()
        .map(|e| {
            [
                when(e.when, tz),
                text(e.task_id.as_deref()),
                text(e.run_id.as_deref()),
                e.map_index
                    .filter(|i| *i >= 0)
                    .map_or("—".into(), |i| i.to_string()),
                number(e.try_number),
                e.event.clone(),
                text(e.owner.as_deref()),
                mask_json_text(&text(e.extra.as_deref())),
            ]
        })
        .collect()
}

/// Splits `text` into lines of at most `width` characters. Breaks at spaces
/// when it can, and keeps the line breaks the text already has.
pub fn wrap(text: &str, width: usize) -> Vec<String> {
    let width = width.max(1);
    let mut out = Vec::new();
    for line in text.split('\n') {
        let chars: Vec<char> = line.chars().collect();
        if chars.len() <= width {
            out.push(line.to_string());
            continue;
        }
        let mut start = 0;
        while start < chars.len() {
            let end = (start + width).min(chars.len());
            let cut = if end == chars.len() || chars[end] == ' ' {
                end
            } else {
                chars[start..end]
                    .iter()
                    .rposition(|c| *c == ' ')
                    .filter(|p| *p > 0)
                    .map_or(end, |p| start + p + 1)
            };
            let piece: String = chars[start..cut].iter().collect();
            out.push(piece.trim_end().to_string());
            start = cut;
            while chars.get(start) == Some(&' ') {
                start += 1;
            }
        }
    }
    out
}

/// A JSON value as the lines to show. A string shows as itself, anything else pretty-printed.
pub fn json_lines(v: &Value) -> Vec<String> {
    match v {
        Value::String(s) => s.lines().map(str::to_string).collect(),
        other => serde_json::to_string_pretty(other)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect(),
    }
}

/// The try the next `[` (`-1`) or `]` (`1`) lands on, from the try now shown
/// (`None` is the newest). `None` when there is no such try.
pub fn step_try(tries: &[TaskInstance], shown: Option<u32>, delta: i32) -> Option<u32> {
    let mut numbers: Vec<u32> = tries.iter().map(|t| t.try_number).collect();
    numbers.sort_unstable();
    numbers.dedup();
    let at = match shown {
        Some(n) => numbers.iter().position(|x| *x == n)?,
        None => numbers.len().checked_sub(1)?,
    };
    let to = at.checked_add_signed(delta as isize)?;
    numbers.get(to).copied()
}

/// Key and value of each rendered field. A value that isn't an object is one row named `value`.
pub fn rendered_rows(v: &Value) -> Vec<(String, Value)> {
    match v {
        Value::Object(map) => map.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        other => vec![("value".into(), other.clone())],
    }
}

/// Fixed order for the common states, then the rest by name.
fn state_counts<'a>(states: impl Iterator<Item = &'a str>) -> String {
    let mut counts: Vec<(&str, usize)> = Vec::new();
    for s in states {
        match counts.iter_mut().find(|(name, _)| *name == s) {
            Some((_, n)) => *n += 1,
            None => counts.push((s, 1)),
        }
    }
    if counts.is_empty() {
        return "—".into();
    }
    let rank = |s: &str| {
        ["success", "failed", "running", "queued"]
            .iter()
            .position(|x| *x == s)
            .unwrap_or(usize::MAX)
    };
    counts.sort_by(|a, b| rank(a.0).cmp(&rank(b.0)).then(a.0.cmp(b.0)));
    counts
        .iter()
        .map(|(s, n)| format!("{n} {s}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn operator_counts(tasks: &[Task]) -> String {
    let mut counts: Vec<(String, usize)> = Vec::new();
    for t in tasks {
        let name = t.operator_name.clone().unwrap_or_else(|| "unknown".into());
        match counts.iter_mut().find(|(n, _)| *n == name) {
            Some((_, c)) => *c += 1,
            None => counts.push((name, 1)),
        }
    }
    if counts.is_empty() {
        return "—".into();
    }
    counts.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    counts
        .iter()
        .map(|(n, c)| format!("{n} {c}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn duration_spread(durations: &[f64]) -> String {
    if durations.is_empty() {
        return "—".into();
    }
    let max = durations.iter().copied().fold(f64::MIN, f64::max);
    let min = durations.iter().copied().fold(f64::MAX, f64::min);
    let mean = durations.iter().sum::<f64>() / durations.len() as f64;
    format!(
        "{} / {} / {}",
        short_duration(max),
        short_duration(mean),
        short_duration(min)
    )
}

fn schedule(dag: &Dag) -> String {
    let raw = match &dag.schedule_interval {
        Some(ScheduleInterval::Cron(c)) => c.clone(),
        other => schedule_short(other.as_ref(), dag.timetable_description.as_deref()),
    };
    match dag.timetable_description.as_deref() {
        Some(d) if !d.is_empty() && d != raw => format!("{raw} ({d})"),
        _ => raw,
    }
}

fn task_name(task: &Task, fallback: &str) -> String {
    task.task_display_name
        .clone()
        .unwrap_or_else(|| fallback.to_string())
}

/// `2026-11-28 06:00:12` in `tz`, or a dash.
fn when(t: Option<DateTime<Utc>>, tz: Tz) -> String {
    t.map_or_else(
        || "—".into(),
        |t| t.with_timezone(&tz).format("%Y-%m-%d %H:%M:%S").to_string(),
    )
}

/// The reported zone, and the zone the DAG runs in when that differs.
fn timezone(d: &DagDetails, zone: &Zone) -> String {
    let reported = text(d.timezone.as_deref());
    let is_reported = |name: &str| {
        parse_zone(d.timezone.as_deref().unwrap_or("UTC")).is_some_and(|tz| tz.name() == name)
    };
    match zone {
        Zone::Known(name) if is_reported(name) => reported,
        Zone::Known(name) => format!("{reported} (runs as {name})"),
        Zone::Unmatched => format!("{reported} (no zone fits its next run)"),
        Zone::Loading | Zone::Failed => reported,
    }
}

/// The first line of Markdown docs and the key that shows them all.
fn docs(md: Option<&str>) -> String {
    md.and_then(crate::logic::markdown::first_line)
        .map_or_else(|| "—".into(), |line| format!("{line} · D to read"))
}

fn text(s: Option<&str>) -> String {
    s.filter(|s| !s.is_empty()).unwrap_or("—").to_string()
}

fn number(n: Option<i64>) -> String {
    n.map_or_else(|| "—".into(), |n| n.to_string())
}

fn yes_no(b: Option<bool>) -> String {
    match b {
        Some(true) => "yes".into(),
        Some(false) => "no".into(),
        None => "—".into(),
    }
}

fn list(items: &[String]) -> String {
    if items.is_empty() {
        "—".into()
    } else {
        items.join(", ")
    }
}

const HIDDEN: &str = "*** hidden";

/// The value with everything under a secret-looking key replaced, at any depth.
pub fn mask(v: &Value) -> Value {
    match v {
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| {
                    let shown = if should_hide(k) {
                        Value::String(HIDDEN.into())
                    } else {
                        mask(v)
                    };
                    (k.clone(), shown)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(mask).collect()),
        other => other.clone(),
    }
}

/// One `name: default` line per param, secrets masked. A serialized `Param`
/// shows only its `value`; its description and schema are in the trigger form.
fn param_defaults(params: &serde_json::Map<String, Value>) -> String {
    params
        .iter()
        .map(|(name, p)| {
            let default = match p {
                Value::Object(m) if m.contains_key("__class") => {
                    m.get("value").unwrap_or(&Value::Null)
                }
                other => other,
            };
            let shown = if should_hide(name) {
                HIDDEN.to_string()
            } else {
                compact(&mask(default))
            };
            format!("{name}: {shown}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Text that holds a JSON object or array, with its secrets masked. Other text stays as it is.
fn mask_json_text(text: &str) -> String {
    match serde_json::from_str::<Value>(text) {
        Ok(v @ (Value::Object(_) | Value::Array(_))) => mask(&v).to_string(),
        _ => text.to_string(),
    }
}

fn compact(v: &Value) -> String {
    match v {
        Value::Null => "—".into(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn json_field(v: &Value, key: &str) -> String {
    v.get(key).map_or_else(|| "—".into(), compact)
}

fn json_time(v: &Value, key: &str, tz: Tz) -> String {
    let parsed = v
        .get(key)
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|t| t.with_timezone(&Utc));
    when(parsed, tz)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 28, 9, 10, 0).unwrap()
    }

    fn utc_zone() -> Zone {
        Zone::Known("UTC".into())
    }

    fn details() -> DagDetails {
        serde_json::from_value(serde_json::json!({
            "dag_id": "reports_ingest", "is_paused": false, "fileloc": "/r.py",
            "file_token": "t", "owners": ["data-eng"], "tags": [{"name": "reports"}],
            "timetable_description": "At 06:00",
            "schedule_interval": {"__type": "CronExpression", "value": "0 6 * * *"},
            "timezone": "UTC", "params": {"limit": 5},
            "max_active_runs": 16, "catchup": false,
        }))
        .unwrap()
    }

    fn run(id: &str, state: &str, start: &str, end: Option<&str>) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": id, "run_type": "scheduled", "state": state,
            "logical_date": start, "start_date": start, "end_date": end,
        }))
        .unwrap()
    }

    fn task(id: &str) -> Task {
        serde_json::from_value(serde_json::json!({
            "task_id": id, "operator_name": "PythonOperator", "trigger_rule": "all_success",
        }))
        .unwrap()
    }

    fn ti(extra: serde_json::Value) -> TaskInstance {
        let mut v = serde_json::json!({
            "dag_id": "d", "dag_run_id": "r", "task_id": "t", "map_index": -1,
            "state": "failed", "try_number": 3, "max_tries": 2, "hostname": "worker-1",
        });
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(v).unwrap()
    }

    fn value<'a>(fields: &'a Fields, label: &str) -> &'a str {
        fields
            .iter()
            .find(|(l, _)| l == label)
            .unwrap_or_else(|| panic!("no {label:?} in {fields:?}"))
            .1
            .as_str()
    }

    #[test]
    fn dag_fields_have_appendix_labels_in_order() {
        let runs = vec![
            run(
                "a",
                "success",
                "2026-11-27T06:00:00Z",
                Some("2026-11-27T06:12:00Z"),
            ),
            run(
                "b",
                "failed",
                "2026-11-28T06:00:00Z",
                Some("2026-11-28T06:40:00Z"),
            ),
        ];
        let f = dag_fields(&details(), &runs, &[task("t")], &utc_zone(), Tz::UTC, now());
        let labels: Vec<&str> = f.iter().map(|(l, _)| l.as_str()).collect();
        assert_eq!(labels[0], "Runs shown");
        for want in [
            "Max / Mean / Min run duration",
            "Timezone",
            "Params",
            "Owners",
            "Tags",
            "Catchup",
        ] {
            assert!(labels.contains(&want), "{want} missing in {labels:?}");
        }
        let at = |l: &str| labels.iter().position(|x| *x == l).unwrap();
        assert!(at("Max / Mean / Min run duration") < at("DAG ID"));
        assert_eq!(value(&f, "Runs shown"), "2");
        assert_eq!(value(&f, "Runs by state"), "1 success, 1 failed");
        assert_eq!(
            value(&f, "Max / Mean / Min run duration"),
            "40m / 26m / 12m"
        );
        assert_eq!(value(&f, "Timezone"), "UTC");
        assert_eq!(value(&f, "Params"), "limit: 5");
        assert_eq!(value(&f, "Tags"), "reports");
        assert_eq!(value(&f, "Tasks by operator"), "PythonOperator 1");
    }

    fn timezone_line(reported: Option<&str>, zone: Zone) -> String {
        let mut d = details();
        d.timezone = reported.map(str::to_string);
        let f = dag_fields(&d, &[], &[], &zone, Tz::UTC, now());
        value(&f, "Timezone").to_string()
    }

    #[test]
    fn the_timezone_names_the_zone_a_dag_runs_in_when_it_differs() {
        let line = timezone_line(Some("UTC"), Zone::Known("America/Los_Angeles".into()));
        assert_eq!(line, "UTC (runs as America/Los_Angeles)");
    }

    #[test]
    fn the_timezone_says_when_no_zone_fits() {
        let line = timezone_line(Some("UTC"), Zone::Unmatched);
        assert_eq!(line, "UTC (no zone fits its next run)");
    }

    #[test]
    fn the_timezone_is_plain_when_the_reported_zone_is_the_one() {
        assert_eq!(timezone_line(Some("UTC"), Zone::Known("UTC".into())), "UTC");
        assert_eq!(timezone_line(None, Zone::Known("UTC".into())), "—");
        assert_eq!(
            timezone_line(Some("Timezone('UTC')"), Zone::Known("UTC".into())),
            "Timezone('UTC')"
        );
    }

    #[test]
    fn dag_fields_without_runs_say_so() {
        let f = dag_fields(&details(), &[], &[], &utc_zone(), Tz::UTC, now());
        assert_eq!(value(&f, "Runs shown"), "0");
        assert_eq!(value(&f, "Max / Mean / Min run duration"), "—");
    }

    #[test]
    fn run_fields_show_queued_at_gap() {
        let r = run("a", "success", "2026-11-27T06:00:00Z", None);
        let f = run_fields(&r, Tz::UTC, now());
        assert_eq!(value(&f, "Queued at"), "— (not available from the API)");
        assert_eq!(value(&f, "Run ID"), "a");
    }

    #[test]
    fn run_duration_uses_now_when_running() {
        let r = run("a", "running", "2026-11-28T08:40:00Z", None);
        let f = run_fields(&r, Tz::UTC, now());
        assert!(value(&f, "Duration").starts_with("30m"), "{f:?}");
    }

    #[test]
    fn ti_fields_include_executor_default() {
        let f = ti_fields(&ti(serde_json::json!({})), &task("t"), Tz::UTC, now());
        assert_eq!(value(&f, "Executor"), "<default>");
        assert_eq!(value(&f, "Try number"), "3");
        assert_eq!(value(&f, "Hostname"), "worker-1");
        assert_eq!(value(&f, "Trigger rule"), "all_success");
        assert_eq!(value(&f, "Operator"), "PythonOperator");
    }

    #[test]
    fn ti_fields_show_the_triggerer_of_a_deferred_task() {
        let t = ti(serde_json::json!({
            "state": "deferred",
            "trigger": {"classpath": "x.WaitTrigger", "id": 4, "created_date": "2026-11-28T08:00:00Z"},
            "triggerer_job": {"hostname": "trig-1", "latest_heartbeat": "2026-11-28T09:09:00Z"},
        }));
        let f = ti_fields(&t, &task("t"), Tz::UTC, now());
        assert_eq!(value(&f, "Trigger class"), "x.WaitTrigger");
        assert_eq!(value(&f, "Triggerer host"), "trig-1");
    }

    #[test]
    fn event_rows_have_the_eight_event_log_columns() {
        let e: EventLog = serde_json::from_value(serde_json::json!({
            "when": "2026-11-28T06:00:00Z", "task_id": "load", "run_id": "r",
            "map_index": 2, "try_number": 1, "event": "failed", "owner": "airflow",
            "extra": "{}",
        }))
        .unwrap();
        let rows = event_rows(&[e], Tz::UTC);
        assert_eq!(rows[0][1], "load");
        assert_eq!(rows[0][4], "1");
        assert_eq!(rows[0][5], "failed");
    }

    #[test]
    fn wrap_breaks_at_spaces_and_keeps_newlines() {
        assert_eq!(wrap("aaa bbb ccc", 7), vec!["aaa bbb", "ccc"]);
        assert_eq!(wrap("one\ntwo", 10), vec!["one", "two"]);
        assert_eq!(wrap("abcdefgh", 3), vec!["abc", "def", "gh"]);
        assert_eq!(wrap("", 5), vec![""]);
    }

    #[test]
    fn json_lines_pretty_print_but_strings_stay_plain() {
        assert_eq!(json_lines(&serde_json::json!("a\nb")), vec!["a", "b"]);
        assert_eq!(
            json_lines(&serde_json::json!({"a": [1]})),
            vec!["{", "  \"a\": [", "    1", "  ]", "}"]
        );
    }

    #[test]
    fn step_try_walks_between_tries() {
        let tries: Vec<TaskInstance> = (1..=3)
            .map(|n| ti(serde_json::json!({"try_number": n})))
            .collect();
        assert_eq!(step_try(&tries, None, -1), Some(2));
        assert_eq!(step_try(&tries, Some(2), -1), Some(1));
        assert_eq!(step_try(&tries, Some(1), -1), None);
        assert_eq!(step_try(&tries, Some(2), 1), Some(3));
        assert_eq!(step_try(&tries, None, 1), None);
    }

    #[test]
    fn rendered_rows_list_object_keys() {
        let v = serde_json::json!({"b": 1, "a": "x"});
        let keys: Vec<String> = rendered_rows(&v).into_iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec!["a", "b"]);
        assert_eq!(rendered_rows(&serde_json::json!("x"))[0].0, "value");
    }

    #[test]
    fn docs_rows_show_the_first_line_and_the_key() {
        let mut d = details();
        d.doc_md = Some("\n# Building **load** forecast\n\nMore text.".into());
        let f = dag_fields(&d, &[], &[], &utc_zone(), Tz::UTC, now());
        assert_eq!(value(&f, "DAG docs"), "Building load forecast · D to read");
        d.doc_md = Some("  ".into());
        let f = dag_fields(&d, &[], &[], &utc_zone(), Tz::UTC, now());
        assert_eq!(value(&f, "DAG docs"), "—");

        let mut t = task("t");
        t.doc_md = Some("Loads *rows*.".into());
        let ti = ti(serde_json::json!({}));
        assert_eq!(
            value(&ti_fields(&ti, &t, Tz::UTC, now()), "Task docs"),
            "Loads rows. · D to read"
        );
        assert_eq!(
            value(&mapped_fields(&t, &[]), "Task docs"),
            "Loads rows. · D to read"
        );
    }

    #[test]
    fn params_show_each_name_and_default_one_per_line() {
        let mut d = details();
        d.params = serde_json::json!({
            "region": {
                "__class": "airflow.models.param.Param",
                "description": "AWS region for S3 reads.",
                "schema": {"type": ["null", "string"]},
                "value": null,
            },
            "mode": {"__class": "airflow.models.param.Param", "value": "variable"},
            "isos": {"__class": "airflow.models.param.Param", "value": ["PJM", "ERCOT"]},
            "api_token": {"__class": "airflow.models.param.Param", "value": "s3cret"},
            "auth": {"__class": "airflow.models.param.Param", "value": {"password": "p"}},
            "plain": 3,
        })
        .as_object()
        .unwrap()
        .clone();
        let f = dag_fields(&d, &[], &[], &utc_zone(), Tz::UTC, now());
        assert_eq!(
            value(&f, "Params"),
            "api_token: *** hidden\n\
             auth: {\"password\":\"*** hidden\"}\n\
             isos: [\"PJM\",\"ERCOT\"]\n\
             mode: variable\n\
             plain: 3\n\
             region: —"
        );
    }

    #[test]
    fn run_config_params_and_executor_config_hide_secret_values() {
        let conf = serde_json::json!({"api_key": "x", "nested": {"password": "y"}, "table": "t"});
        let mut r = run("a", "success", "2026-11-27T06:00:00Z", None);
        r.conf = Some(conf.clone());
        let f = run_fields(&r, Tz::UTC, now());
        let shown = value(&f, "Run config");
        assert!(!shown.contains('x') || !shown.contains(r#""x""#), "{shown}");
        assert!(!shown.contains(r#""y""#), "{shown}");
        assert!(
            shown.contains("*** hidden") && shown.contains(r#""table":"t""#),
            "{shown}"
        );

        let mut d = details();
        d.params = conf.as_object().unwrap().clone();
        let f = dag_fields(&d, &[], &[], &utc_zone(), Tz::UTC, now());
        assert!(!value(&f, "Params").contains(r#""y""#));
        assert!(value(&f, "Params").contains("*** hidden"));

        let t = ti(serde_json::json!({"executor_config": conf.to_string()}));
        let f = ti_fields(&t, &task("t"), Tz::UTC, now());
        assert!(!value(&f, "Executor config").contains(r#""x""#));
        assert!(value(&f, "Executor config").contains("*** hidden"));
    }

    #[test]
    fn event_log_details_hide_secret_values_when_they_are_json() {
        let e: EventLog = serde_json::from_value(serde_json::json!({
            "when": "2026-11-28T06:00:00Z", "event": "cli",
            "extra": "{\"password\": \"hunter2\", \"host\": \"h\"}",
        }))
        .unwrap();
        let rows = event_rows(&[e], Tz::UTC);
        assert!(!rows[0][7].contains("hunter2"), "{}", rows[0][7]);
        assert!(rows[0][7].contains("*** hidden") && rows[0][7].contains("\"host\""));
        let plain: EventLog = serde_json::from_value(serde_json::json!({
            "when": "2026-11-28T06:00:00Z", "event": "cli", "extra": "not json",
        }))
        .unwrap();
        assert_eq!(event_rows(&[plain], Tz::UTC)[0][7], "not json");
    }
}
