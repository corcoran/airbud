//! A fake Airflow whose state never changes. Every time is set from the moment
//! it starts, so a test sees the same DAG list at any hour:
//!
//! - `reports_ingest` runs daily at 06:00, from 6 days back. Five runs pass,
//!   then the newest fails at `load_rows` with the recorded demo log.
//! - `retry_demo` runs every 20 minutes. `fetch` passes on try 3 after two
//!   timeouts, then `publish` fails on try 2.
//! - `weather_hourly` runs hourly for 9 days, except three hours 3 days back.
//!   Its newest run started today, on the hour.
//! - `pacific_prices` runs at 13:30 Los Angeles time. Airflow names its zone
//!   UTC, and only its start date carries the offset.
//! - `mapped_fanout` runs daily at 03:00. Its task `process` maps over 12
//!   items, and instance 6 (`item=7`) fails in every run.
//! - `billing_monthly`'s next run is on a day of the month with two digits.
//! - `broken_dag.py` has an import error.
//!
//! - User `viewer` gets 403 on every write and on the variable and connection
//!   lists, as Airflow's Viewer role does.
//!   Any user's clear dry run gets an empty list.
//!
//! Nothing is ever running, so no screen waits on a run that may finish.

use airbud::logic::zone::named;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::path::Path;

use airbud::logic::zone::Tz;
use jiff::{RoundMode, SignedDuration, Span, Timestamp, TimestampRound, Unit};
use serde_json::{Value, json};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const HEALTH: &str = include_str!("../fixtures/v1/health.json");
const VERSION: &str = include_str!("../fixtures/v1/version.json");
const IMPORT_ERRORS: &str = include_str!("../fixtures/v1/import_errors.json");
const LOAD_ROWS_LOG: &str = include_str!("../fixtures/v1/log_failed.txt");
const START: &str = "2026-10-30T00:00:00+00:00";
/// Basic auth for `viewer:viewer`.
const VIEWER_AUTH: &str = "Basic dmlld2VyOnZpZXdlcg==";
const DAGS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/dags");

struct Dag {
    id: &'static str,
    name: &'static str,
    cron: String,
    every: &'static str,
    tags: &'static [&'static str],
    tasks: &'static [&'static str],
    next: Timestamp,
    start_date: &'static str,
}

struct Run {
    dag: &'static str,
    run_id: String,
    state: &'static str,
    logical: Timestamp,
    interval_end: Timestamp,
    start: Timestamp,
    end: Timestamp,
    id: usize,
}

struct Ti {
    dag: &'static str,
    run_id: String,
    task: &'static str,
    map_index: i64,
    state: &'static str,
    try_number: u32,
    start: Timestamp,
    end: Timestamp,
}

/// `mapped_fanout`'s instances, and the one that fails.
const MAPPED: i64 = 12;
const MAPPED_FAILS: i64 = 6;

struct World {
    dags: Vec<Dag>,
    runs: Vec<Run>,
    tis: Vec<Ti>,
}

fn stamp(t: Timestamp) -> String {
    t.to_string()
}

fn at(day: Timestamp, hour: u32, minute: u32) -> Timestamp {
    let local = Tz::UTC.day(day).at(hour as i8, minute as i8, 0, 0);
    Tz::UTC.earliest(local).unwrap()
}

/// `t` cut down to a whole number of `step` `unit`s.
fn whole(t: Timestamp, unit: Unit, step: i64) -> Timestamp {
    let down = TimestampRound::new()
        .smallest(unit)
        .increment(step)
        .mode(RoundMode::Trunc);
    t.round(down).unwrap()
}

impl World {
    fn new(now: Timestamp) -> Self {
        let today = at(now, 0, 0);
        let mut runs = Vec::new();
        let mut tis = Vec::new();
        let mut add = |dag: &'static str,
                       logical: Timestamp,
                       interval_end: Timestamp,
                       state: &'static str,
                       tasks: &[(&'static str, &'static str, u32)]| {
            let run_id = format!("scheduled__{}", stamp(logical));
            let start = interval_end + SignedDuration::from_secs(1);
            let mut t = start;
            for &(task, task_state, try_number) in tasks {
                let indexes = if dag == "mapped_fanout" {
                    0..MAPPED
                } else {
                    -1..0
                };
                for map_index in indexes {
                    let state = match map_index {
                        -1 => task_state,
                        MAPPED_FAILS => "failed",
                        _ => "success",
                    };
                    tis.push(Ti {
                        dag,
                        run_id: run_id.clone(),
                        task,
                        map_index,
                        state,
                        try_number,
                        start: t,
                        end: t + SignedDuration::from_secs(2),
                    });
                }
                t += SignedDuration::from_secs(2);
            }
            runs.push(Run {
                dag,
                run_id,
                state,
                logical,
                interval_end,
                start,
                end: t,
                id: 0,
            });
        };

        // The newest 06:00 at least 10 minutes back, so its run has ended
        let mut six = at(now, 6, 0);
        if now < six + SignedDuration::from_mins(10) {
            six -= SignedDuration::from_hours(24);
        }
        for back in (0..6).rev() {
            let end = six - SignedDuration::from_hours(24 * back);
            let failed = back == 0;
            add(
                "reports_ingest",
                end - SignedDuration::from_hours(24),
                end,
                if failed { "failed" } else { "success" },
                &[
                    ("extract", "success", 1),
                    ("load_rows", if failed { "failed" } else { "success" }, 1),
                ],
            );
        }

        let twenty = whole(now, Unit::Minute, 20) - SignedDuration::from_mins(20);
        for back in (0..3).rev() {
            let end = twenty - SignedDuration::from_mins(20 * back);
            add(
                "retry_demo",
                end - SignedDuration::from_mins(20),
                end,
                "failed",
                &[("fetch", "success", 3), ("publish", "failed", 2)],
            );
        }

        let mut three = at(now, 3, 0);
        if now < three + SignedDuration::from_mins(10) {
            three -= SignedDuration::from_hours(24);
        }
        for back in (0..3).rev() {
            let end = three - SignedDuration::from_hours(24 * back);
            add(
                "mapped_fanout",
                end - SignedDuration::from_hours(24),
                end,
                "failed",
                &[("process", "failed", 1)],
            );
        }

        // On the hour, so the newest run is today's at any time of day
        let hour = whole(now, Unit::Hour, 1);
        let gap = Tz::UTC.day(today - SignedDuration::from_hours(24 * 3));
        for back in (0..24 * 9).rev() {
            let end = hour - SignedDuration::from_hours(back);
            let logical = end - SignedDuration::from_hours(1);
            if Tz::UTC.day(logical) == gap && (10..=12).contains(&Tz::UTC.at(logical).hour()) {
                continue;
            }
            add(
                "weather_hourly",
                end - SignedDuration::from_hours(1),
                end,
                "success",
                &[("fetch", "success", 1)],
            );
        }

        // 13:30 in Los Angeles, in UTC: the newest that has passed by 10 minutes
        let la = named("America/Los_Angeles");
        let la_fire = |day: jiff::civil::Date| la.earliest(day.at(13, 30, 0, 0)).unwrap();
        let mut la_day = la.day(now);
        if now < la_fire(la_day) + SignedDuration::from_mins(10) {
            la_day = la_day.yesterday().unwrap();
        }
        for back in (0..6).rev() {
            let day = la_day - SignedDuration::from_hours(24 * back);
            add(
                "pacific_prices",
                la_fire(day.yesterday().unwrap()),
                la_fire(day),
                "success",
                &[("fetch", "success", 1)],
            );
        }
        let pacific_next = la_fire(la_day.tomorrow().unwrap());

        // On a two-digit day of the month, the widest next-run label
        let mut billing_day = today + SignedDuration::from_hours(24 * 2);
        while Tz::UTC.day(billing_day).day() < 10 {
            billing_day += SignedDuration::from_hours(24);
        }
        let next_billing = at(billing_day, 22, 0);
        let billing_cron = format!("0 22 {} * *", Tz::UTC.day(billing_day).day());
        let months_before = |n: i64| (Tz::UTC.at(next_billing) - Span::new().months(n)).timestamp();
        add(
            "billing_monthly",
            months_before(2),
            months_before(1),
            "success",
            &[("send", "success", 1)],
        );

        runs.sort_by_key(|r| r.start);
        for (i, run) in runs.iter_mut().enumerate() {
            run.id = i + 1;
        }

        let dags = vec![
            Dag {
                id: "billing_monthly",
                name: "billing_monthly",
                cron: billing_cron,
                every: "At 22:00, on one day of the month",
                tags: &["billing"],
                tasks: &["send"],
                next: next_billing,
                start_date: START,
            },
            Dag {
                id: "mapped_fanout",
                name: "mapped_fanout",
                cron: "0 3 * * *".into(),
                every: "At 03:00",
                tags: &["fanout"],
                tasks: &["process"],
                next: three + SignedDuration::from_hours(24),
                start_date: START,
            },
            Dag {
                id: "pacific_prices",
                name: "Pacific prices (LA time)",
                cron: "30 13 * * *".into(),
                every: "At 13:30",
                tags: &["prices"],
                tasks: &["fetch"],
                next: pacific_next,
                // Midnight in Los Angeles, in UTC
                start_date: "2026-11-01T07:00:00+00:00",
            },
            Dag {
                id: "reports_ingest",
                name: "Ingest vendor reports",
                cron: "0 6 * * *".into(),
                every: "At 06:00",
                tags: &["DEMO-101", "reports"],
                tasks: &["extract", "load_rows"],
                next: six + SignedDuration::from_hours(24),
                start_date: START,
            },
            Dag {
                id: "retry_demo",
                name: "retry_demo",
                cron: "*/20 * * * *".into(),
                every: "Every 20 minutes",
                tags: &["retries"],
                tasks: &["fetch", "publish"],
                next: twenty + SignedDuration::from_mins(40),
                start_date: START,
            },
            Dag {
                id: "weather_hourly",
                name: "weather_hourly",
                cron: "0 * * * *".into(),
                every: "Every hour",
                tags: &["weather"],
                tasks: &["fetch"],
                next: hour + SignedDuration::from_hours(1),
                start_date: START,
            },
        ];
        World { dags, runs, tis }
    }

    fn dag_json(dag: &Dag, interval: SignedDuration) -> Value {
        let token = dag.id;
        json!({
            "dag_id": dag.id, "dag_display_name": dag.name, "description": null,
            "file_token": token, "fileloc": format!("/opt/airflow/dags/{}.py", dag.id),
            "is_active": true, "is_paused": false, "is_subdag": false,
            "has_import_errors": false, "has_task_concurrency_limits": false,
            "max_active_runs": 16, "max_active_tasks": 16, "owners": ["airflow"],
            "next_dagrun": stamp(dag.next - interval),
            "next_dagrun_create_after": stamp(dag.next),
            "next_dagrun_data_interval_start": stamp(dag.next - interval),
            "next_dagrun_data_interval_end": stamp(dag.next),
            "schedule_interval": {"__type": "CronExpression", "value": dag.cron},
            "timetable_description": dag.every,
            "tags": dag.tags.iter().map(|t| json!({"name": t})).collect::<Vec<_>>(),
        })
    }

    fn interval(dag: &str) -> SignedDuration {
        match dag {
            "reports_ingest" | "mapped_fanout" | "pacific_prices" => SignedDuration::from_hours(24),
            "billing_monthly" => SignedDuration::from_hours(24 * 30),
            "retry_demo" => SignedDuration::from_mins(20),
            "weather_hourly" => SignedDuration::from_hours(1),
            _ => SignedDuration::from_hours(24 * 7),
        }
    }

    fn dag(&self, id: &str) -> Option<&Dag> {
        self.dags.iter().find(|d| d.id == id)
    }

    fn run_json(run: &Run) -> Value {
        json!({
            "dag_id": run.dag, "dag_run_id": run.run_id, "run_type": "scheduled",
            "state": run.state, "conf": {}, "note": null, "external_trigger": false,
            "logical_date": stamp(run.logical), "execution_date": stamp(run.logical),
            "data_interval_start": stamp(run.logical),
            "data_interval_end": stamp(run.interval_end),
            "start_date": stamp(run.start), "end_date": stamp(run.end),
            "queued_at": stamp(run.start), "last_scheduling_decision": stamp(run.end),
        })
    }

    fn ti_json(&self, ti: &Ti) -> Value {
        let run = self
            .runs
            .iter()
            .find(|r| r.dag == ti.dag && r.run_id == ti.run_id)
            .unwrap();
        let kwargs = if ti.map_index >= 0 {
            json!({"item": ti.map_index + 1})
        } else {
            json!({})
        };
        json!({
            "dag_id": ti.dag, "dag_run_id": ti.run_id, "task_id": ti.task,
            "task_display_name": ti.task, "map_index": ti.map_index, "state": ti.state,
            "try_number": ti.try_number, "max_tries": ti.try_number.max(1) - 1,
            "execution_date": stamp(run.logical),
            "start_date": stamp(ti.start), "end_date": stamp(ti.end),
            "queued_when": stamp(ti.start), "duration": 2.0,
            "operator": "PythonOperator", "hostname": "9a0e0e523e51", "unixname": "airflow",
            "pid": 283, "pool": "default_pool", "pool_slots": 1, "priority_weight": 1,
            "queue": "default", "executor": null, "executor_config": "{}", "note": null,
            "rendered_fields": {"op_args": [], "op_kwargs": kwargs, "templates_dict": null},
            "rendered_map_index": null, "sla_miss": null, "trigger": null,
            "triggerer_job": null,
        })
    }

    fn log(&self, ti: &Ti, try_number: u32) -> String {
        match (ti.dag, ti.task, ti.state) {
            ("reports_ingest", "load_rows", "failed") => LOAD_ROWS_LOG.to_string(),
            ("mapped_fanout", "process", "failed") => format!(
                "9a0e0e523e51\n\
                 [{0}] {{taskinstance.py:2865}} INFO - Starting attempt {1} of 1\n\
                 [{0}] {{taskinstance.py:3310}} ERROR - Task failed with exception\n\
                 Traceback (most recent call last):\n  \
                 File \"/opt/airflow/dags/mapped_fanout.py\", line 9, in process\n    \
                 raise ValueError(f\"item {{item}} could not be processed\")\n\
                 ValueError: item {2} could not be processed\n",
                stamp(ti.start),
                try_number,
                ti.map_index + 1,
            ),
            ("retry_demo", "publish", _) => format!(
                "9a0e0e523e51\n\
                 [{0}] {{taskinstance.py:2865}} INFO - Starting attempt {1} of 2\n\
                 [{0}] {{taskinstance.py:3310}} ERROR - Task failed with exception\n\
                 Traceback (most recent call last):\n  \
                 File \"/opt/airflow/dags/retry_demo.py\", line 16, in publish\n    \
                 raise ValueError(\"publish target rejected the batch: 3 rows missing site_id\")\n\
                 ValueError: publish target rejected the batch: 3 rows missing site_id\n",
                stamp(ti.start),
                try_number,
            ),
            ("retry_demo", "fetch", _) if try_number < 3 => format!(
                "9a0e0e523e51\n\
                 [{0}] {{taskinstance.py:2865}} INFO - Starting attempt {1} of 3\n\
                 [{0}] {{taskinstance.py:3310}} ERROR - Task failed with exception\n\
                 Traceback (most recent call last):\n  \
                 File \"/opt/airflow/dags/retry_demo.py\", line 11, in fetch\n    \
                 raise ConnectionError(f\"price API timed out (try {{ti.try_number}} of 3)\")\n\
                 ConnectionError: price API timed out (try {1} of 3)\n",
                stamp(ti.start),
                try_number,
            ),
            _ => format!(
                "9a0e0e523e51\n\
                 [{0}] {{taskinstance.py:2865}} INFO - Starting attempt {1} of 1\n\
                 [{0}] {{python.py:240}} INFO - Done. Returned value was: None\n",
                stamp(ti.start),
                try_number,
            ),
        }
    }
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

fn none(key: &str) -> ResponseTemplate {
    ok(json!({key: [], "total_entries": 0}))
}

fn time(v: &Value) -> Option<Timestamp> {
    v.as_str()?.parse().ok()
}

/// Keeps the runs that pass Airflow's date bounds and states.
fn keep(run: &Run, bound: &dyn Fn(&str) -> Option<Timestamp>, states: &[String]) -> bool {
    let checks = [
        ("execution_date_gte", run.logical, Ordering::Less),
        ("execution_date_lte", run.logical, Ordering::Greater),
        ("start_date_gte", run.start, Ordering::Less),
        ("start_date_lte", run.start, Ordering::Greater),
        ("end_date_gte", run.end, Ordering::Less),
        ("end_date_lte", run.end, Ordering::Greater),
    ];
    let in_bounds = checks
        .iter()
        .all(|(key, t, bad)| bound(key).is_none_or(|b| t.cmp(&b) != *bad));
    in_bounds && (states.is_empty() || states.iter().any(|s| s == run.state))
}

fn sort(runs: &mut [&Run], order_by: Option<&str>) {
    let order = order_by.unwrap_or("id");
    let (key, desc) = match order.strip_prefix('-') {
        Some(k) => (k, true),
        None => (order, false),
    };
    runs.sort_by(|a, b| {
        let o = match key {
            "execution_date" => a.logical.cmp(&b.logical),
            "start_date" => a.start.cmp(&b.start),
            "end_date" => a.end.cmp(&b.end),
            _ => a.id.cmp(&b.id),
        };
        if desc { o.reverse() } else { o }
    });
}

fn page(items: Vec<Value>, key: &str, offset: usize, limit: usize) -> ResponseTemplate {
    let total = items.len();
    let items: Vec<Value> = items.into_iter().skip(offset).take(limit).collect();
    ok(json!({key: items, "total_entries": total}))
}

fn decode(segment: &str) -> String {
    urlencoding::decode(segment).map_or_else(|_| segment.to_string(), |s| s.into_owned())
}

impl Respond for World {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let path = request.url.path();
        let Some(route) = path.strip_prefix("/api/v1") else {
            return ResponseTemplate::new(404);
        };
        let query: HashMap<String, String> = request.url.query_pairs().into_owned().collect();
        let states: Vec<String> = request
            .url
            .query_pairs()
            .filter(|(k, _)| k == "state")
            .map(|(_, v)| v.into_owned())
            .collect();
        let number = |key: &str, default: usize| {
            query
                .get(key)
                .and_then(|v| v.parse().ok())
                .unwrap_or(default)
        };
        let parts: Vec<String> = route.split('/').skip(1).map(decode).collect();
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        let method = request.method.as_str();

        let viewer = request
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            == Some(VIEWER_AUTH);
        let read_post = parts.last() == Some(&"list");
        if viewer && matches!(method, "POST" | "PATCH" | "DELETE") && !read_post {
            return ResponseTemplate::new(403);
        }
        if viewer && matches!(parts.first(), Some(&("variables" | "connections"))) {
            return ResponseTemplate::new(403);
        }
        let dry_run = serde_json::from_slice::<Value>(&request.body)
            .is_ok_and(|body| body["dry_run"] == json!(true));
        if method == "POST"
            && matches!(parts.as_slice(), ["dags", _, "clearTaskInstances"])
            && dry_run
        {
            return ok(json!({ "task_instances": [] }));
        }

        match (method, parts.as_slice()) {
            ("GET", ["health"]) => ok(serde_json::from_str(HEALTH).unwrap()),
            ("GET", ["version"]) => ok(serde_json::from_str(VERSION).unwrap()),
            ("GET", ["dags"]) => {
                let dags = self
                    .dags
                    .iter()
                    .map(|d| Self::dag_json(d, Self::interval(d.id)))
                    .collect();
                page(dags, "dags", number("offset", 0), number("limit", 100))
            }
            ("GET", ["importErrors"]) => ok(serde_json::from_str(IMPORT_ERRORS).unwrap()),
            ("GET", ["variables"]) => none("variables"),
            ("GET", ["connections"]) => none("connections"),
            ("GET", ["eventLogs"]) => none("event_logs"),
            ("GET", ["dagWarnings"]) => none("dag_warnings"),
            ("GET", ["dagSources", token]) => {
                match std::fs::read_to_string(Path::new(DAGS_DIR).join(format!("{token}.py"))) {
                    Ok(text) => ResponseTemplate::new(200).set_body_string(text),
                    Err(_) => ResponseTemplate::new(404),
                }
            }
            ("GET", ["dags", id, "details"]) => match self.dag(id) {
                Some(dag) => {
                    let mut v = Self::dag_json(dag, Self::interval(id));
                    for (k, val) in [
                        ("catchup", json!(false)),
                        ("concurrency", json!(16)),
                        ("dag_run_timeout", Value::Null),
                        ("dataset_expression", Value::Null),
                        ("default_view", json!("grid")),
                        ("doc_md", Value::Null),
                        ("end_date", Value::Null),
                        ("orientation", json!("LR")),
                        ("params", json!({})),
                        ("render_template_as_native_obj", json!(false)),
                        ("start_date", json!(dag.start_date)),
                        ("template_searchpath", Value::Null),
                        ("timezone", json!("UTC")),
                    ] {
                        v[k] = val;
                    }
                    ok(v)
                }
                None => ResponseTemplate::new(404),
            },
            ("GET", ["dags", id, "tasks"]) => match self.dag(id) {
                Some(dag) => {
                    let tasks: Vec<Value> = dag
                        .tasks
                        .iter()
                        .enumerate()
                        .map(|(i, t)| {
                            let down: Vec<&str> =
                                dag.tasks.get(i + 1).into_iter().copied().collect();
                            json!({
                                "task_id": t, "task_display_name": t,
                                "operator_name": "PythonOperator", "downstream_task_ids": down,
                                "is_mapped": dag.id == "mapped_fanout", "trigger_rule": "all_success",
                                "doc_md": null,
                            })
                        })
                        .collect();
                    ok(json!({"tasks": tasks, "total_entries": dag.tasks.len()}))
                }
                None => ResponseTemplate::new(404),
            },
            ("GET", ["dags", id, "dagRuns"]) => {
                let bound = |key: &str| query.get(key).and_then(|v| v.parse().ok());
                let mut runs: Vec<&Run> = self
                    .runs
                    .iter()
                    .filter(|r| r.dag == *id && keep(r, &bound, &states))
                    .collect();
                sort(&mut runs, query.get("order_by").map(String::as_str));
                let runs = runs.into_iter().map(Self::run_json).collect();
                page(runs, "dag_runs", number("offset", 0), number("limit", 100))
            }
            ("GET", ["dags", id, "dagRuns", run]) => self
                .runs
                .iter()
                .find(|r| r.dag == *id && r.run_id == *run)
                .map_or(ResponseTemplate::new(404), |r| ok(Self::run_json(r))),
            ("POST", ["dags", "~", "dagRuns", "list"]) => {
                let body: Value = request.body_json().unwrap_or_default();
                let ids: Vec<&str> = body["dag_ids"]
                    .as_array()
                    .map(|a| a.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                let states: Vec<String> = body["states"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|s| s.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                let bound = |key: &str| time(&body[key]);
                let mut runs: Vec<&Run> = self
                    .runs
                    .iter()
                    .filter(|r| {
                        (ids.is_empty() || ids.contains(&r.dag)) && keep(r, &bound, &states)
                    })
                    .collect();
                sort(&mut runs, body["order_by"].as_str());
                let runs = runs.into_iter().map(Self::run_json).collect();
                let offset = body["page_offset"].as_u64().unwrap_or(0) as usize;
                let limit = body["page_limit"].as_u64().unwrap_or(100) as usize;
                page(runs, "dag_runs", offset, limit)
            }
            ("POST", ["dags", "~", "dagRuns", "~", "taskInstances", "list"]) => {
                let body: Value = request.body_json().unwrap_or_default();
                let list = |key: &str| -> Vec<String> {
                    body[key]
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(|s| s.as_str().map(String::from))
                                .collect()
                        })
                        .unwrap_or_default()
                };
                let (ids, runs, states) = (list("dag_ids"), list("dag_run_ids"), list("state"));
                let tis: Vec<Value> = self
                    .tis
                    .iter()
                    .filter(|t| ids.is_empty() || ids.iter().any(|d| d == t.dag))
                    .filter(|t| runs.is_empty() || runs.contains(&t.run_id))
                    .filter(|t| states.is_empty() || states.iter().any(|s| s == t.state))
                    .map(|t| self.ti_json(t))
                    .collect();
                let total = tis.len();
                ok(json!({"task_instances": tis, "total_entries": total}))
            }
            ("GET", ["dags", id, "dagRuns", run, "taskInstances"]) => {
                let tis: Vec<Value> = self
                    .tis
                    .iter()
                    .filter(|t| t.dag == *id && t.run_id == *run)
                    .map(|t| self.ti_json(t))
                    .collect();
                let total = tis.len();
                ok(json!({"task_instances": tis, "total_entries": total}))
            }
            ("GET", ["dags", id, "dagRuns", run, "taskInstances", task, rest @ ..]) => {
                // A mapped instance is `{task}/{map_index}/…`, but its log and
                // XComs take `?map_index=`
                let (map_index, rest) = match rest.split_first() {
                    Some((first, tail)) if first.parse::<i64>().is_ok() => {
                        (first.parse().unwrap(), tail)
                    }
                    _ => {
                        let asked = query.get("map_index").and_then(|v| v.parse().ok());
                        (asked.unwrap_or(-1), rest)
                    }
                };
                if rest == ["listMapped"] {
                    let tis: Vec<Value> = self
                        .tis
                        .iter()
                        .filter(|t| t.dag == *id && t.run_id == *run && t.task == *task)
                        .filter(|t| t.map_index >= 0)
                        .map(|t| self.ti_json(t))
                        .collect();
                    let total = tis.len();
                    return ok(json!({"task_instances": tis, "total_entries": total}));
                }
                let Some(ti) = self.tis.iter().find(|t| {
                    t.dag == *id && t.run_id == *run && t.task == *task && t.map_index == map_index
                }) else {
                    return ResponseTemplate::new(404);
                };
                match rest {
                    [] => ok(self.ti_json(ti)),
                    ["tries"] => {
                        let tries: Vec<Value> = (1..=ti.try_number)
                            .map(|n| {
                                let mut v = self.ti_json(ti);
                                v["try_number"] = json!(n);
                                if n < ti.try_number {
                                    v["state"] = json!("failed");
                                }
                                v
                            })
                            .collect();
                        let total = tries.len();
                        ok(json!({"task_instances": tries, "total_entries": total}))
                    }
                    ["dependencies"] => ok(json!({"dependencies": []})),
                    ["xcomEntries"] => none("xcom_entries"),
                    ["logs", n] => {
                        let n: u32 = n.parse().unwrap_or(1);
                        let text = self.log(ti, n);
                        let plain = request
                            .headers
                            .get("accept")
                            .is_some_and(|v| v.to_str().unwrap_or("").contains("text/plain"));
                        if plain {
                            ResponseTemplate::new(200).set_body_string(text)
                        } else {
                            let (host, body) = text.split_once('\n').unwrap_or(("", &text));
                            let escaped = body
                                .replace('\\', "\\\\")
                                .replace('\'', "\\'")
                                .replace('\n', "\\n");
                            ok(json!({
                                "content": format!("[('{host}', '{escaped}')]"),
                                "continuation_token": "end",
                            }))
                        }
                    }
                    _ => ResponseTemplate::new(404),
                }
            }
            _ => ResponseTemplate::new(404),
        }
    }
}

/// Starts the fake on `runtime`. Keep the server alive for the whole test.
pub fn start(runtime: &tokio::runtime::Runtime) -> MockServer {
    runtime.block_on(async {
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(World::new(Timestamp::now()))
            .mount(&server)
            .await;
        server
    })
}

/// A config with one instance per name, each on `url`, then `extra`. Its
/// source block maps the remote DAG folder to `demo/dags`, as
/// `demo/airbud.yaml` does.
pub fn config(dir: &Path, url: &str, names: &[&str], extra: &str) -> std::path::PathBuf {
    config_as(dir, url, names, "admin", "", extra)
}

/// Like `config`, logged in as `username` (the password is the same word),
/// with `instance_lines` added to each instance block.
pub fn config_as(
    dir: &Path,
    url: &str,
    names: &[&str],
    username: &str,
    instance_lines: &str,
    extra: &str,
) -> std::path::PathBuf {
    let mut text = String::from("show_splash: never\ninstances:\n");
    for name in names {
        text.push_str(&format!(
            "  - name: {name}\n    kind: airflow\n    url: {url}\n    username: {username}\n    password: {username}\n    source:\n      dags: {DAGS_DIR}\n      remote_dags: /opt/airflow/dags\n{instance_lines}"
        ));
    }
    text.push_str("hide_tags_matching: '^DEMO-\\d+$'\n");
    text.push_str(extra);
    let path = dir.join("fixed.yaml");
    std::fs::write(&path, text).unwrap();
    path
}
