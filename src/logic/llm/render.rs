//! The text `Y` copies: a DAG's runs, failures and needs as short Markdown for an LLM.
//! Free text (logs, error lines, rendered fields, conf, params, event extras, warnings
//! and traces) goes through `redact`. The app's own words never do.

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde_json::{Map, Value};

use crate::airflow::types::{
    Dag, DagRun, EventLog, ImportError, RunState, ScheduleInterval, Task, TaskInstance, TiState,
};
use crate::logic::failure::{error_summary, first_failed_task};
use crate::logic::format::{schedule_short, short_duration};
use crate::logic::grid::task_order;
use crate::logic::imports::Comparison;
use crate::logic::llm::events::by_people;
use crate::logic::llm::needs::{
    Need, NeedKind, NeedStatus, logged_connections, with_logged_connections,
};
use crate::logic::llm::redact::redact;
use crate::logic::llm::trim::{self, Keep, Prepared, cut_line, thousands};
use crate::logic::runs::run_time;
use crate::logic::schedule::{dag_zone, parse_zone};
use crate::logic::secrets;
use crate::model::llm::{FailureDetail, LlmBrokenFile, LlmBundle, Part};

const RENDERED_CUT: usize = 2048;
const EXTRA_CUT: usize = 300;
const SHORT_ERROR_CUT: usize = 40;
const MAX_IMPORTS: usize = 20;
/// With `tasks_near_failure_only`, tasks this many steps or fewer from a failed task stay.
const NEAR_FAILURE: usize = 2;

/// Which files the Needs section was scanned from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scanned {
    /// The local DAG file and this many files in all, its imports included.
    Local(usize),
    DeployedOnly,
    Nothing,
}

/// How much of each part to write. `FULL` writes everything; the size cap tightens it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    pub history_errors: usize,
    pub events: usize,
    /// The first focus run's logs, then the second's.
    pub logs: [Keep; 2],
    pub rendered_names_only: bool,
    pub tasks_near_failure_only: bool,
    pub trace_tail: Option<usize>,
    pub trimmed: bool,
}

impl Limits {
    pub const FULL: Limits = Limits {
        history_errors: 5,
        events: 10,
        logs: [trim::FULL; 2],
        rendered_names_only: false,
        tasks_near_failure_only: false,
        trace_tail: None,
        trimmed: false,
    };
}

/// The most bytes the copied text may have.
pub const MAX_BYTES: usize = 32 * 1024;

const CUT_MARKER: &str = "\n… cut at 32 KB";

/// `FULL`, then one rung per cut 1 to 8 of the size cap, each keeping the cuts before it.
/// Cut 9, the end of the text, is `render_dag_capped`'s last resort.
pub fn ladder() -> Vec<Limits> {
    let mut rung = Limits {
        trimmed: true,
        history_errors: 3,
        ..Limits::FULL
    };
    let mut rungs = vec![Limits::FULL, rung];
    rung.events = 5;
    rungs.push(rung);
    rung.logs[1] = Keep {
        head: 0,
        tail: 10,
        every_error_block: true,
    };
    rungs.push(rung);
    rung.logs[0] = rung.logs[1];
    rungs.push(rung);
    rung.rendered_names_only = true;
    rungs.push(rung);
    rung.tasks_near_failure_only = true;
    rungs.push(rung);
    rung.trace_tail = Some(20);
    rungs.push(rung);
    for keep in &mut rung.logs {
        keep.every_error_block = false;
    }
    rungs.push(rung);
    rungs
}

/// The first rung of the ladder that fits in `MAX_BYTES`. When none does, the last rung
/// cut at `MAX_BYTES` with a marker. The newest failure is written before the needs and
/// events, so the end cut reaches it last. The logs are read once for every rung.
pub fn render_dag_capped(cx: &DagContext) -> Rendered {
    let logs = Logs::of(cx);
    let mut last = None;
    for limits in ladder() {
        let rendered = render_with(cx, &logs, &limits);
        if rendered.text.len() <= MAX_BYTES {
            return rendered;
        }
        last = Some(rendered);
    }
    let mut rendered = last.expect("the ladder is never empty");
    cut_end(&mut rendered.text);
    rendered
}

/// Cuts `text` to `MAX_BYTES` with `CUT_MARKER` at the end. A fence the cut
/// leaves open is closed before the marker.
fn cut_end(text: &mut String) {
    let room = MAX_BYTES - CUT_MARKER.len();
    let mut at = floor_boundary(text, room);
    let close = loop {
        let close = open_fence(&text[..at]).map_or_else(String::new, |fence| format!("\n{fence}"));
        if at + close.len() <= room {
            break close;
        }
        at = floor_boundary(text, room - close.len());
    };
    text.truncate(at);
    text.push_str(&close);
    text.push_str(CUT_MARKER);
}

/// The fence of the block still open at the end of `text`. A fence is a line of
/// backticks only, and closes on one at least as long.
fn open_fence(text: &str) -> Option<&str> {
    let mut open: Option<&str> = None;
    for line in text.lines() {
        if line.len() < 3 || !line.bytes().all(|b| b == b'`') {
            continue;
        }
        match open {
            Some(fence) if line.len() >= fence.len() => open = None,
            Some(_) => {}
            None => open = Some(line),
        }
    }
    open
}

pub struct DagContext<'a> {
    pub bundle: &'a LlmBundle,
    pub instance: &'a str,
    pub mwaa: bool,
    pub tz: Tz,
    pub zone: &'a str,
    pub now: DateTime<Utc>,
    pub web_url: Option<&'a str>,
    pub local_root: Option<&'a str>,
    pub remote_root: Option<&'a str>,
    /// The DAG file's local path, home written `~`. `None` without a local copy.
    pub local_file: Option<&'a str>,
    /// The local files the DAG file imports, relative to the local dags folder.
    pub imports: &'a [String],
    /// `None` when there is a local copy but the deployed source didn't load to compare it with.
    pub comparison: Option<Comparison>,
    pub needs: &'a [Need],
    pub scanned: Scanned,
    pub import_error: Option<&'a ImportError>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Rendered {
    pub text: String,
    pub redactions: usize,
}

impl DagContext<'_> {
    fn runs(&self) -> &[DagRun] {
        self.bundle.runs.as_deref().unwrap_or(&[])
    }

    fn tis(&self) -> &[TaskInstance] {
        self.bundle.tis.as_deref().unwrap_or(&[])
    }

    fn frame(&self) -> impl Fn(&str) -> Option<String> + '_ {
        |path: &str| relative(path, self.remote_root)
    }
}

/// Each failure's log and the import-error trace, read once, and each log's exception
/// line. The DAG's zone is worked out once with them.
struct Logs<'a> {
    /// In `bundle.failures` order. The `Err` is why the log didn't load.
    failures: Vec<Result<FailureLog, &'a str>>,
    import_trace: Option<Prepared>,
    /// The code-scanned needs plus the connections the failure logs name, found in the
    /// whole raw log, not the trimmed one.
    needs: Vec<Need>,
    /// The zone the DAG fires in (see `dag_zone`). `None` when no zone fits.
    zone: Option<String>,
}

struct FailureLog {
    lines: Prepared,
    error: Option<String>,
}

impl<'a> Logs<'a> {
    fn of(cx: &DagContext<'a>) -> Logs<'a> {
        let failures = cx
            .bundle
            .failures
            .iter()
            .map(|f| match &f.log {
                Ok(log) => Ok(FailureLog {
                    lines: Prepared::task_log(log, cx.tz),
                    error: error_summary(log),
                }),
                Err(reason) => Err(reason.as_str()),
            })
            .collect();
        let runs: Vec<&DagRun> = cx.runs().iter().collect();
        Logs {
            failures,
            import_trace: cx.import_error.map(|e| Prepared::trace(&e.stack_trace)),
            needs: with_logged_connections(cx.needs, &logged_in_failures(cx)),
            zone: dag_zone(&cx.bundle.details, cx.tz, &runs),
        }
    }
}

pub fn render_dag(cx: &DagContext, limits: &Limits) -> Rendered {
    render_with(cx, &Logs::of(cx), limits)
}

fn render_with(cx: &DagContext, logs: &Logs, limits: &Limits) -> Rendered {
    let mut doc = Doc::default();
    dag_section(&mut doc, cx, logs, limits);
    tasks_section(&mut doc, cx, limits);
    runs_section(&mut doc, cx, logs, limits);
    failure_sections(&mut doc, cx, logs, limits);
    running_now(&mut doc, cx);
    needs_section(
        &mut doc,
        &logs.needs,
        cx.scanned,
        cx.mwaa,
        &cx.bundle.variables,
        &cx.bundle.connections,
    );
    events_section(&mut doc, cx, limits);
    let header = Header {
        title: &cx.bundle.dag_id,
        instance: cx.instance,
        version: &cx.bundle.version,
        tz: cx.tz,
        zone: cx.zone,
        now: cx.now,
        local_root: cx.local_root,
        remote_root: cx.remote_root,
    };
    Rendered {
        text: format!(
            "{}\n{}",
            header.text(doc.redactions, limits.trimmed),
            doc.text
        ),
        redactions: doc.redactions,
    }
}

pub struct FileContext<'a> {
    pub answer: &'a LlmBrokenFile,
    pub import_error: &'a ImportError,
    pub instance: &'a str,
    pub mwaa: bool,
    pub tz: Tz,
    pub zone: &'a str,
    pub now: DateTime<Utc>,
    pub local_root: Option<&'a str>,
    pub remote_root: Option<&'a str>,
    /// The file's local path, home written `~`. `None` without a local copy.
    pub local_file: Option<&'a str>,
    /// The local files it imports, relative to the local dags folder.
    pub imports: &'a [String],
    pub local_exists: bool,
    pub needs: &'a [Need],
    pub scanned: Scanned,
}

/// A DAG file that failed to import: its error and what the file needs.
pub fn render_broken_file(cx: &FileContext) -> Rendered {
    let error = cx.import_error;
    let path = relative(&error.filename, cx.remote_root).unwrap_or_else(|| error.filename.clone());
    let mut doc = Doc::default();
    doc.section("## Import error");
    let copy = if cx.local_exists {
        "local copy"
    } else {
        "no local copy"
    };
    let mut file = vec![format!(
        "file: {} ({copy})",
        cx.local_file.unwrap_or(&error.filename)
    )];
    file.extend(
        error
            .timestamp
            .map(|at| format!("recorded {}", stamp(at, cx.tz))),
    );
    doc.line(file.join(" · "));
    imports_line(&mut doc, cx.imports);
    doc.line("trace:");
    let frame = |path: &str| relative(path, cx.remote_root);
    let trace = Prepared::trace(&error.stack_trace);
    doc.block(&trace_lines(&trace, &frame, None));
    needs_section(
        &mut doc,
        cx.needs,
        cx.scanned,
        cx.mwaa,
        &cx.answer.variables,
        &cx.answer.connections,
    );
    let header = Header {
        title: &path,
        instance: cx.instance,
        version: &cx.answer.version,
        tz: cx.tz,
        zone: cx.zone,
        now: cx.now,
        local_root: cx.local_root,
        remote_root: cx.remote_root,
    };
    let mut text = format!("{}\n{}", header.text(doc.redactions, false), doc.text);
    if text.len() > MAX_BYTES {
        text = format!("{}\n{}", header.text(doc.redactions, true), doc.text);
        cut_end(&mut text);
    }
    Rendered {
        text,
        redactions: doc.redactions,
    }
}

/// The local files the DAG file imports: the first `MAX_IMPORTS`, then a count of the rest.
fn imports_line(doc: &mut Doc, imports: &[String]) {
    if imports.is_empty() {
        return;
    }
    let mut list = imports
        .iter()
        .take(MAX_IMPORTS)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if imports.len() > MAX_IMPORTS {
        list.push_str(&format!(", +{} more", imports.len() - MAX_IMPORTS));
    }
    doc.line(format!("imports: {list}"));
}

/// The text so far, and how many secrets were hidden in it.
#[derive(Default)]
struct Doc {
    text: String,
    redactions: usize,
}

impl Doc {
    fn line(&mut self, line: impl AsRef<str>) {
        self.text.push_str(line.as_ref());
        self.text.push('\n');
    }

    /// A blank line, then `heading`.
    fn section(&mut self, heading: impl AsRef<str>) {
        if !self.text.is_empty() {
            self.text.push('\n');
        }
        self.line(heading);
    }

    /// Free text with its secrets hidden.
    fn scrub(&mut self, text: &str) -> String {
        let redacted = redact(text);
        self.redactions += redacted.count;
        redacted.text
    }

    /// Free text in a fenced block. Redacted as one piece, so a secret spanning
    /// lines is still found, then each line is cut at 2 KB. The fence is longer
    /// than any run of backticks in the text, so the text can't close it.
    fn block(&mut self, lines: &[String]) {
        let scrubbed = self.scrub(&lines.join("\n"));
        let body = scrubbed
            .split('\n')
            .map(cut_line)
            .collect::<Vec<_>>()
            .join("\n");
        let fence = "`".repeat(longest_run(&body, '`').max(2) + 1);
        self.line(&fence);
        self.line(body);
        self.line(&fence);
    }
}

/// The first lines: what this is, where it came from and how to read it.
struct Header<'a> {
    title: &'a str,
    instance: &'a str,
    version: &'a Part<String>,
    tz: Tz,
    zone: &'a str,
    now: DateTime<Utc>,
    local_root: Option<&'a str>,
    remote_root: Option<&'a str>,
}

impl Header<'_> {
    fn text(&self, redactions: usize, trimmed: bool) -> String {
        let mut doc = Doc::default();
        let mut title = format!("# {} · {}", self.title, self.instance);
        if let Ok(version) = self.version {
            title.push_str(&format!(" · Airflow {version}"));
        }
        doc.line(title);
        let mut about = format!(
            "airbud read this data from Airflow at {} {} and changed nothing. It has no source files. To see the code, open the paths below or ask the user.",
            stamp(self.now, self.tz),
            self.zone
        );
        if redactions > 0 {
            let word = plural(redactions, "secret");
            about.push_str(&format!(" airbud hid {redactions} {word}."));
        }
        if trimmed {
            about.push_str(" airbud cut parts of this text to fit in 32 KB.");
        }
        doc.line(about);
        let roots: Vec<String> = [("local", self.local_root), ("deployed", self.remote_root)]
            .into_iter()
            .filter_map(|(word, root)| Some(format!("{word} {}/", root?.trim_end_matches('/'))))
            .collect();
        if !roots.is_empty() {
            doc.line(format!("Paths: {}", roots.join(", ")));
        }
        if let Err(reason) = self.version {
            doc.line(failed("Airflow version", reason));
        }
        doc.text
    }
}

fn dag_section(doc: &mut Doc, cx: &DagContext, logs: &Logs, limits: &Limits) {
    let details = &cx.bundle.details;
    let dag = &details.dag;
    doc.section("## DAG");
    if let Some(url) = cx.web_url {
        doc.line(format!("web: {url}"));
    }
    let path = cx.local_file.unwrap_or(&dag.fileloc);
    let copy = match (cx.comparison, &cx.bundle.source) {
        (Some(Comparison::Matches), _) => "local matches deployed".to_string(),
        (Some(Comparison::Differs), _) => "local differs from deployed".to_string(),
        (Some(Comparison::NoLocal), _) => "no local copy".to_string(),
        (None, Err(reason)) => {
            format!("local copy, but airbud couldn't load the deployed source: {reason}")
        }
        (None, Ok(_)) => "local copy".to_string(),
    };
    let mut file = vec![format!("file: {path} ({copy})")];
    file.extend(
        dag.last_parsed_time
            .map(|at| format!("parsed {}", stamp(at, cx.tz))),
    );
    doc.line(file.join(" · "));
    imports_line(doc, cx.imports);
    if let Some(desc) = dag.description.as_deref().filter(|d| !d.trim().is_empty()) {
        let desc = doc.scrub(&one_line(desc));
        doc.line(format!("desc: {desc}"));
    }
    let mut how = vec![
        format!(
            "schedule: {}",
            schedule(dag, details.timezone.as_deref(), logs.zone.as_deref())
        ),
        if dag.is_paused { "paused" } else { "active" }.to_string(),
    ];
    how.extend(
        details
            .catchup
            .map(|on| format!("catchup {}", if on { "on" } else { "off" })),
    );
    how.extend(dag.max_active_runs.map(|n| format!("max runs {n}")));
    how.extend(
        details
            .dag_run_timeout
            .as_ref()
            .and_then(timeout)
            .map(|t| format!("timeout {t}")),
    );
    doc.line(how.join(" · "));
    let mut who = Vec::new();
    if !dag.owners.is_empty() {
        who.push(format!("owner: {}", dag.owners.join(", ")));
    }
    if !dag.tags.is_empty() {
        let tags: Vec<&str> = dag.tags.iter().map(|t| t.name.as_str()).collect();
        who.push(format!("tags: {}", tags.join(", ")));
    }
    if !who.is_empty() {
        doc.line(who.join(" · "));
    }
    if !details.params.is_empty() {
        let params = doc.scrub(&params(&details.params));
        doc.line(format!("params: {params}"));
    }
    match &cx.bundle.warnings {
        Ok(warnings) => {
            for warning in warnings {
                let message = doc.scrub(&one_line(&warning.message));
                doc.line(format!("warning: {}: {message}", warning.warning_type));
            }
        }
        Err(reason) => doc.line(failed("warnings", reason)),
    }
    if let (Some(_), Err(reason)) = (cx.comparison, &cx.bundle.source) {
        doc.line(failed("deployed source", reason));
    }
    if let (Some(error), Some(trace)) = (cx.import_error, &logs.import_trace) {
        let recorded = error
            .timestamp
            .map(|at| format!(", recorded {}", stamp(at, cx.tz)))
            .unwrap_or_default();
        doc.line(format!("import error{recorded}:"));
        doc.block(&trace_lines(trace, &cx.frame(), limits.trace_tail));
    }
}

/// A cron schedule as written, then the zone it fires in; anything else in short.
/// Then Airflow's description. The cron and the description are in the DAG's zone, not
/// the zone that run times use.
fn schedule(dag: &Dag, reported: Option<&str>, fires_in: Option<&str>) -> String {
    let short = match &dag.schedule_interval {
        Some(ScheduleInterval::Cron(cron)) => cron_zone(cron, reported, fires_in),
        other => schedule_short(other.as_ref(), dag.timetable_description.as_deref()),
    };
    match dag.timetable_description.as_deref() {
        Some(about) if !about.is_empty() && about != short => format!("{short} ({about})"),
        _ => short,
    }
}

/// `cron` and the zone it fires in. Airflow reports UTC for a zone set only through
/// `start_date`, so the reported zone follows when it is not that one.
fn cron_zone(cron: &str, reported: Option<&str>, fires_in: Option<&str>) -> String {
    let reported = reported.filter(|z| !z.is_empty());
    let Some(zone) = fires_in else {
        return format!("{cron} (no zone fits its runs)");
    };
    let is_reported = parse_zone(reported.unwrap_or("UTC")).is_some_and(|tz| tz.name() == zone);
    match reported {
        None if is_reported => cron.to_string(),
        Some(_) if is_reported => format!("{cron} {zone}"),
        Some(reported) => format!("{cron} {zone} (Airflow reports {reported})"),
        None => format!("{cron} {zone} (Airflow reports no zone)"),
    }
}

fn timeout(value: &Value) -> Option<String> {
    let secs = match value {
        Value::Number(n) => n.as_f64()?,
        Value::Object(o) if o.get("__type").and_then(Value::as_str) == Some("TimeDelta") => {
            let field = |name: &str| o.get(name).and_then(Value::as_f64).unwrap_or(0.0);
            field("days") * 86_400.0 + field("seconds") + field("microseconds") / 1e6
        }
        _ => return None,
    };
    Some(short_duration(secs))
}

/// `name=value` for each param, with a `Param`'s value rather than its whole definition.
fn params(params: &Map<String, Value>) -> String {
    let pairs: Vec<String> = params
        .iter()
        .map(|(name, param)| {
            let value = match param {
                Value::Object(o) if o.contains_key("__class") => {
                    o.get("value").unwrap_or(&Value::Null)
                }
                other => other,
            };
            format!("{name}={value}")
        })
        .collect();
    pairs.join(", ")
}

/// An import-error trace, trimmed, and only its last `tail` lines when set.
fn trace_lines(
    trace: &Prepared,
    frame: &dyn Fn(&str) -> Option<String>,
    tail: Option<usize>,
) -> Vec<String> {
    let mut lines = trace.trim(frame, trim::FULL).lines;
    if let Some(cut) = tail
        .and_then(|tail| lines.len().checked_sub(tail))
        .filter(|cut| *cut > 0)
    {
        lines.drain(..cut);
        lines.insert(0, format!("… {} lines", thousands(cut)));
    }
    lines
}

fn tasks_section(doc: &mut Doc, cx: &DagContext, limits: &Limits) {
    let tasks = match &cx.bundle.tasks {
        Err(reason) => {
            doc.section(failed("tasks", reason));
            return;
        }
        Ok(tasks) if tasks.is_empty() => return,
        Ok(tasks) => tasks,
    };
    let failed_tasks: HashSet<&str> = cx
        .bundle
        .failures
        .iter()
        .map(|f| f.ti.task_id.as_str())
        .collect();
    let near = limits
        .tasks_near_failure_only
        .then(|| near_failure(tasks, &failed_tasks));
    let by_id: HashMap<&str, &Task> = tasks.iter().map(|t| (t.task_id.as_str(), t)).collect();
    doc.section("## Tasks (upstream first)");
    let order = task_order(tasks);
    let rank: HashMap<&str, usize> = order
        .iter()
        .enumerate()
        .map(|(i, id)| (id.as_str(), i))
        .collect();
    let mut left_out = 0;
    for id in &order {
        if near
            .as_ref()
            .is_some_and(|near| !near.contains(id.as_str()))
        {
            left_out += 1;
        } else {
            doc.line(task_line(by_id[id.as_str()], &rank));
        }
    }
    if left_out > 0 {
        doc.line(format!("… {left_out} more {}", plural(left_out, "task")));
    }
}

/// `rank` is each task's place in the section. Airflow sends downstream ids
/// in an order that can change between parses, so they are listed by it.
fn task_line(task: &Task, rank: &HashMap<&str, usize>) -> String {
    let mut line = task.task_id.clone();
    if let Some(operator) = &task.operator_name {
        line.push_str(&format!(" {operator}"));
    }
    if task.is_mapped == Some(true) {
        line.push_str(" mapped");
    }
    if let Some(rule) = task.trigger_rule.as_deref().filter(|r| *r != "all_success") {
        line.push_str(&format!(" trigger {rule}"));
    }
    if !task.downstream_task_ids.is_empty() {
        let mut down: Vec<&str> = task
            .downstream_task_ids
            .iter()
            .map(String::as_str)
            .collect();
        down.sort_by_key(|id| (rank.get(id).copied().unwrap_or(usize::MAX), *id));
        line.push_str(&format!(" → {}", down.join(", ")));
    }
    line
}

/// The tasks at most `NEAR_FAILURE` steps up or down from one in `failed`.
fn near_failure<'a>(tasks: &'a [Task], failed: &HashSet<&str>) -> HashSet<&'a str> {
    let mut next: HashMap<&str, Vec<&str>> = HashMap::new();
    for task in tasks {
        for down in &task.downstream_task_ids {
            next.entry(&task.task_id).or_default().push(down);
            next.entry(down).or_default().push(&task.task_id);
        }
    }
    let mut near: HashSet<&str> = tasks
        .iter()
        .map(|t| t.task_id.as_str())
        .filter(|id| failed.contains(id))
        .collect();
    let mut edge: Vec<&str> = near.iter().copied().collect();
    for _ in 0..NEAR_FAILURE {
        edge = edge
            .iter()
            .flat_map(|id| next.get(id).into_iter().flatten().copied())
            .filter(|id| near.insert(id))
            .collect();
    }
    near
}

fn runs_section(doc: &mut Doc, cx: &DagContext, logs: &Logs, limits: &Limits) {
    let runs = match &cx.bundle.runs {
        Err(reason) => {
            doc.section(failed("runs", reason));
            return;
        }
        Ok(runs) => runs,
    };
    if runs.is_empty() {
        doc.section("## Runs");
        doc.line("This DAG has no runs yet.");
        return;
    }
    let mut about = Vec::new();
    about.extend(
        runs.iter()
            .find(|r| r.state == RunState::Success)
            .map(|r| format!("last success {}", run_label(r, cx.tz))),
    );
    about.extend(failing_since(runs).map(|r| format!("failing since {}", run_label(r, cx.tz))));
    if !runs.iter().any(|r| r.state == RunState::Failed) {
        about.push("no failed runs".to_string());
    }
    doc.section(format!("## Runs ({} newest)", runs.len()));
    doc.line(about.join(" · "));
    doc.line("| run | state | took | failed task | error |");
    doc.line("|---|---|---|---|---|");
    let mut above: Option<String> = None;
    let mut history_left = limits.history_errors;
    let mut at = 0;
    while at < runs.len() {
        let streak = runs[at..]
            .iter()
            .take_while(|r| r.state == RunState::Success && r.run_type == runs[at].run_type)
            .count();
        if streak >= FOLD_AT {
            let streak = &runs[at..at + streak];
            let label = with_type(
                format!(
                    "{} → {}",
                    run_label(&streak[0], cx.tz),
                    run_label(&streak[streak.len() - 1], cx.tz)
                ),
                &streak[0],
            );
            let state = format!("success ×{}", streak.len());
            doc.line(row(&[&label, &state, &streak_took(streak), "", ""]));
            at += streak.len();
            continue;
        }
        let run = &runs[at];
        at += 1;
        let (task, error) = if run.state == RunState::Failed {
            run_failure(cx, logs, run, &mut history_left)
        } else {
            (None, None)
        };
        let error = match error {
            Some(e) if above.as_ref() == Some(&e) => "same".to_string(),
            Some(e) => {
                let shown = cut_line(&doc.scrub(&e)).into_owned();
                above = Some(e);
                shown
            }
            None => String::new(),
        };
        let label = with_type(run_label(run, cx.tz), run);
        let took = took(run).map(short_duration).unwrap_or_default();
        let task = task.unwrap_or_default();
        doc.line(row(&[&label, run.state.as_str(), &took, &task, &error]));
    }
    let mut done = finished_durations(runs);
    if done.len() > 1 {
        done.sort_by(f64::total_cmp);
        doc.line(format!(
            "durations: min {} · median {} · max {}",
            short_duration(done[0]),
            short_duration(median(done.clone()).unwrap_or_default()),
            short_duration(done[done.len() - 1])
        ));
    }
    if let Err(reason) = &cx.bundle.tis {
        doc.line(failed("task instances", reason));
    }
}

/// A streak of this many successes of one run type in a row becomes one table row.
const FOLD_AT: usize = 3;

/// `label` with the run's type after it, unless the run is scheduled.
fn with_type(mut label: String, run: &DagRun) -> String {
    if run.run_type != "scheduled" {
        label.push_str(&format!(" {}", run.run_type));
    }
    label
}

/// The shortest and longest time in a folded streak, or one time when they match.
fn streak_took(streak: &[DagRun]) -> String {
    let times: Vec<f64> = streak.iter().filter_map(took).collect();
    let min = times.iter().copied().fold(f64::INFINITY, f64::min);
    let max = times.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if times.is_empty() {
        return String::new();
    }
    let (low, high) = (short_duration(min), short_duration(max));
    if low == high {
        low
    } else {
        format!("{low}–{high}")
    }
}

/// A failed run's failed task and error line: from its failure when it is a focus,
/// else from the batch and the history, while `history_left` lasts.
fn run_failure(
    cx: &DagContext,
    logs: &Logs,
    run: &DagRun,
    history_left: &mut usize,
) -> (Option<String>, Option<String>) {
    let failures = &cx.bundle.failures;
    if let Some(at) = failures.iter().position(|f| f.run_id == run.dag_run_id) {
        let error = logs.failures[at]
            .as_ref()
            .ok()
            .and_then(|log| log.error.clone());
        return (Some(failures[at].ti.task_id.clone()), error);
    }
    let run_tis: Vec<TaskInstance> = cx
        .tis()
        .iter()
        .filter(|t| t.dag_run_id == run.dag_run_id)
        .cloned()
        .collect();
    let task = first_failed_task(&run_tis).map(|t| t.task_id.clone());
    let error = cx
        .bundle
        .history_errors
        .get(&run.dag_run_id)
        .filter(|_| *history_left > 0)
        .cloned();
    if error.is_some() {
        *history_left -= 1;
    }
    (task, error)
}

/// A table row. A `|` in a cell is escaped so it can't split the cell.
fn row(cells: &[&str]) -> String {
    let mut out = "|".to_string();
    for cell in cells {
        if !cell.is_empty() {
            out.push(' ');
            out.push_str(&cell.replace('|', "\\|"));
        }
        out.push_str(" |");
    }
    out
}

/// The oldest run of the unbroken streak of failed finished runs at the top.
fn failing_since(runs: &[DagRun]) -> Option<&DagRun> {
    runs.iter()
        .filter(|r| finished(r))
        .take_while(|r| r.state == RunState::Failed)
        .last()
}

fn failure_sections(doc: &mut Doc, cx: &DagContext, logs: &Logs, limits: &Limits) {
    let newest = cx.bundle.failures.first().map(|f| f.run_id.as_str());
    let mut written: HashSet<&str> = HashSet::new();
    for (failure, log) in cx.bundle.failures.iter().zip(&logs.failures) {
        let keep = if Some(failure.run_id.as_str()) == newest {
            limits.logs[0]
        } else {
            limits.logs[1]
        };
        let first_in_run = written.insert(failure.run_id.as_str());
        let log = log.as_ref().map_err(|reason| *reason);
        failure_section(doc, cx, limits, failure, log, keep, first_in_run);
    }
}

fn failure_label(cx: &DagContext, failure: &FailureDetail) -> String {
    cx.runs()
        .iter()
        .find(|r| r.dag_run_id == failure.run_id)
        .map_or_else(|| failure.run_id.clone(), |r| run_label(r, cx.tz))
}

/// Each connection id that a failure log names, with the label of the newest failure
/// that names it.
fn logged_in_failures(cx: &DagContext) -> Vec<(String, String)> {
    let mut seen: Vec<(String, String)> = Vec::new();
    for failure in &cx.bundle.failures {
        let Ok(log) = &failure.log else { continue };
        for id in logged_connections(log) {
            if !seen.iter().any(|(known, _)| *known == id) {
                seen.push((id, failure_label(cx, failure)));
            }
        }
    }
    seen
}

/// The run's own lines (its interval and conf, the tasks it held back) are written
/// with its first failure only.
fn failure_section(
    doc: &mut Doc,
    cx: &DagContext,
    limits: &Limits,
    failure: &FailureDetail,
    log: Result<&FailureLog, &str>,
    keep: Keep,
    first_in_run: bool,
) {
    let ti = &failure.ti;
    let run = cx.runs().iter().find(|r| r.dag_run_id == failure.run_id);
    let label = failure_label(cx, failure);
    doc.section(format!("## Failure: {label} · {}", ti_name(ti)));
    if let Some(run) = run.filter(|_| first_in_run) {
        run_line(doc, cx, run);
    }
    // Airflow's `max_tries` counts retries, so the last allowed try is one more.
    let mut task = vec![match ti.max_tries {
        Some(retries) => format!("try {} of {}", ti.try_number, retries + 1),
        None => format!("try {}", ti.try_number),
    }];
    if let Some(took) = ti.duration {
        let usual = usual_task(cx.tis(), &ti.task_id)
            .map(|u| format!(" (usual {})", short_duration(u)))
            .unwrap_or_default();
        task.push(format!("{}{usual}", short_duration(took)));
    }
    task.extend(
        ti.hostname
            .as_deref()
            .filter(|h| !h.is_empty())
            .map(|h| format!("host {h}")),
    );
    doc.line(format!("task: {}", task.join(" · ")));
    let last_error = log.ok().and_then(|log| log.error.as_deref());
    tries_line(doc, failure, last_error);
    if first_in_run {
        let held: BTreeSet<&str> = cx
            .tis()
            .iter()
            .filter(|t| t.dag_run_id == failure.run_id)
            .filter(|t| matches!(t.state, TiState::UpstreamFailed | TiState::Skipped))
            .map(|t| t.task_id.as_str())
            .collect();
        if !held.is_empty() {
            let held: Vec<&str> = held.into_iter().collect();
            doc.line(format!("upstream failed or skipped: {}", held.join(", ")));
        }
    }
    if !failure.other_failed_map_indexes.is_empty() {
        let indexes: Vec<String> = failure
            .other_failed_map_indexes
            .iter()
            .map(i64::to_string)
            .collect();
        doc.line(format!("other failed map indexes: {}", indexes.join(", ")));
    }
    rendered_line(doc, ti, limits.rendered_names_only);
    match log {
        Err(reason) => doc.line(failed("log", reason)),
        Ok(log) => {
            let trimmed = log.lines.trim(&cx.frame(), keep);
            if trimmed.lines.is_empty() {
                doc.line(format!("log, try {}: empty", ti.try_number));
            } else {
                doc.line(format!(
                    "log, try {} ({} lines → {}):",
                    ti.try_number,
                    thousands(trimmed.total),
                    thousands(trimmed.lines.len())
                ));
                doc.block(&trimmed.lines);
            }
        }
    }
}

fn run_line(doc: &mut Doc, cx: &DagContext, run: &DagRun) {
    let mut parts = Vec::new();
    if let (Some(start), Some(end)) = (run.data_interval_start, run.data_interval_end) {
        parts.push(format!(
            "data {} → {}",
            stamp(start, cx.tz),
            stamp(end, cx.tz)
        ));
    }
    if let Some(conf) = run.conf.as_ref().filter(|c| !is_empty(c)) {
        let conf = doc.scrub(&conf.to_string());
        parts.push(format!("conf {conf}"));
    }
    if !parts.is_empty() {
        doc.line(format!("run: {}", parts.join(" · ")));
    }
}

/// Each try with its state and duration. An error the same as the one shown
/// before it is written `same`. The last try's error is `last_error`, from its log.
fn tries_line(doc: &mut Doc, failure: &FailureDetail, last_error: Option<&str>) {
    let tries = match &failure.tries {
        Err(reason) => {
            doc.line(failed("tries", reason));
            return;
        }
        Ok(tries) if tries.len() < 2 => return,
        Ok(tries) => tries,
    };
    let mut above: Option<&str> = None;
    let mut parts = Vec::new();
    for t in tries {
        let mut part = format!("{} {}", t.try_number, t.state.as_str().unwrap_or("none"));
        if let Some(took) = t.duration {
            part.push_str(&format!(" {}", short_duration(took)));
        }
        let error = t
            .error
            .as_deref()
            .or_else(|| last_error.filter(|_| t.try_number == failure.ti.try_number));
        match error {
            Some(e) if above == Some(e) => part.push_str(" same"),
            Some(e) => {
                part.push_str(&format!(" {}", short_error(doc, e)));
                above = Some(e);
            }
            None => {}
        }
        parts.push(part);
    }
    doc.line(format!("tries: {}", parts.join(" · ")));
}

/// An error line cut to its exception's name, like `UniqueViolation…`.
fn short_error(doc: &mut Doc, error: &str) -> String {
    let redacted = redact(error);
    let short = match redacted.text.split_once(": ") {
        Some((name, _)) if !name.contains(char::is_whitespace) => {
            format!("{}…", name.rsplit('.').next().unwrap_or(name))
        }
        _ => cut_chars(&redacted.text, SHORT_ERROR_CUT),
    };
    if short.contains("***") {
        doc.redactions += redacted.count;
    }
    short
}

/// Rendered template fields, empty ones left out, each value cut at `RENDERED_CUT` bytes.
fn rendered_line(doc: &mut Doc, ti: &TaskInstance, names_only: bool) {
    let Some(Value::Object(fields)) = &ti.rendered_fields else {
        return;
    };
    let fields: Vec<(&String, &Value)> = fields.iter().filter(|(_, v)| !is_empty(v)).collect();
    if fields.is_empty() {
        return;
    }
    if names_only {
        let names: Vec<&str> = fields.iter().map(|(name, _)| name.as_str()).collect();
        doc.line(format!("rendered: {}", names.join(", ")));
        return;
    }
    let parts: Vec<String> = fields
        .iter()
        .map(|(name, value)| {
            let field = doc.scrub(&format!("{name}={value}"));
            let room = name.len() + 1 + RENDERED_CUT;
            if field.len() > room {
                format!("{} (cut at 2 KB)", &field[..floor_boundary(&field, room)])
            } else {
                field
            }
        })
        .collect();
    doc.line(format!("rendered: {}", parts.join(" · ")));
}

fn running_now(doc: &mut Doc, cx: &DagContext) {
    let runs = cx.runs();
    let Some(run) = runs
        .first()
        .filter(|r| matches!(r.state, RunState::Running | RunState::Queued))
    else {
        return;
    };
    let mut heading = format!("## Running now: {}", run_label(run, cx.tz));
    if run.state == RunState::Queued {
        heading.push_str(" · queued");
    } else if let Some(start) = run.start_date {
        let usual = median(finished_durations(runs));
        heading.push_str(&format!(" · {}", so_far(start, cx.now, usual)));
    }
    doc.section(heading);
    let running: Vec<String> = cx
        .tis()
        .iter()
        .filter(|t| t.dag_run_id == run.dag_run_id && t.state == TiState::Running)
        .map(|t| match t.start_date {
            Some(start) => {
                let usual = usual_task(cx.tis(), &t.task_id);
                format!("{} {}", ti_name(t), so_far(start, cx.now, usual))
            }
            None => ti_name(t),
        })
        .collect();
    if !running.is_empty() {
        doc.line(format!("running: {}", running.join(" · ")));
    }
    for waiting in &cx.bundle.waiting {
        let task = &waiting.task_id;
        match &waiting.reasons {
            Ok(reasons) if reasons.is_empty() => doc.line(format!("waiting: {task}")),
            Ok(reasons) => doc.line(waiting_line(task, reasons)),
            Err(reason) => doc.line(failed(&format!("waiting: {task}"), reason)),
        }
    }
}

/// One `waiting:` line. A trigger-rule reason that names upstream tasks becomes
/// "waits for X". A "Task Instance State" reason only says the task has not run,
/// so it is dropped when another reason exists.
fn waiting_line(task: &str, reasons: &[(String, String)]) -> String {
    let others = reasons.len() > 1;
    let mut upstream = false;
    let mut parts = Vec::new();
    for (name, reason) in reasons {
        if others && name == "Task Instance State" {
            continue;
        }
        match upstream_tasks(name, reason) {
            Some(names) => {
                upstream = parts.is_empty();
                parts.push(format!("waits for {}", names.join(", ")));
            }
            None => parts.push(format!("{name}: {reason}")),
        }
    }
    let join = if upstream { " " } else { ": " };
    format!("waiting: {task}{join}{}", parts.join(" · "))
}

/// The task names in `upstream_task_ids={'a', 'b'}` of a "Trigger Rule" reason.
fn upstream_tasks(name: &str, reason: &str) -> Option<Vec<String>> {
    if name != "Trigger Rule" {
        return None;
    }
    let (_, rest) = reason.split_once("upstream_task_ids={")?;
    let (set, _) = rest.split_once('}')?;
    let names: Vec<String> = set
        .split(',')
        .map(|n| n.trim().trim_matches(['\'', '"']).to_string())
        .filter(|n| !n.is_empty())
        .collect();
    (!names.is_empty()).then_some(names)
}

fn so_far(start: DateTime<Utc>, now: DateTime<Utc>, usual: Option<f64>) -> String {
    let secs = (now - start).num_seconds() as f64;
    match usual {
        Some(usual) => format!(
            "{} so far (usual {})",
            short_duration(secs),
            short_duration(usual)
        ),
        None => format!("{} so far", short_duration(secs)),
    }
}

/// Found or not found for each name, never a value. Airflow's lists hold only what
/// is in its own database, so the heading says where else a name may be.
fn needs_section(
    doc: &mut Doc,
    needs: &[Need],
    scanned: Scanned,
    mwaa: bool,
    variables: &Part<Vec<String>>,
    connections: &Part<Vec<String>>,
) {
    let intro = match scanned {
        Scanned::Local(n) => scanned_line(&format!("{n} {}", plural(n, "file"))),
        Scanned::DeployedOnly => scanned_line("only the deployed DAG file"),
        Scanned::Nothing if needs.is_empty() => return,
        Scanned::Nothing => "airbud found these connections in the failure logs.".to_string(),
    };
    if needs.is_empty() {
        doc.section("## Needs");
        doc.line(intro);
        doc.line("airbud found no variables or connections.");
        return;
    }
    let store = if mwaa {
        "Secrets Manager"
    } else {
        "a secrets backend"
    };
    doc.section("## Needs");
    doc.line(intro);
    doc.line(format!(
        "\"not found\" means that the name is not in Airflow's list. It may still be in {store}."
    ));
    if needs.iter().any(|n| n.name.is_none()) {
        doc.line("\"unreadable\" means that airbud could not tell which name the code uses.");
    }
    let lists = [
        (NeedKind::Variable, "variables", variables),
        (NeedKind::Connection, "connections", connections),
    ];
    for (kind, word, list) in lists {
        if let Err(reason) = list
            && needs.iter().any(|n| n.kind == kind)
        {
            doc.line(failed(word, reason));
        }
    }
    let known = |list: &Part<Vec<String>>| {
        list.as_ref()
            .ok()
            .map(|names| names.iter().cloned().collect::<HashSet<String>>())
    };
    let (variables, connections) = (known(variables), known(connections));
    let mut grouped: BTreeSet<(NeedKind, &str)> = BTreeSet::new();
    for need in needs {
        let (word, names) = match need.kind {
            NeedKind::Variable => ("var", &variables),
            NeedKind::Connection => ("conn", &connections),
        };
        let name = need.name.as_deref().unwrap_or_default();
        let at = match &need.via {
            Some(via) => format!(
                "{} of {} values of {}, {}",
                via.index, via.count, via.constant, need.at
            ),
            None => need.at.clone(),
        };
        let line = match need.status(names.as_ref()) {
            NeedStatus::Found => format!("{word} {name}: found ({at})"),
            NeedStatus::NotFound => format!("{word} {name}: not found ({at})"),
            NeedStatus::NotFoundDefault(_) if secrets::should_hide(name) => {
                doc.redactions += 1;
                format!("{word} {name}: not found, default *** ({at})")
            }
            NeedStatus::NotFoundDefault(default) => {
                let default = doc.scrub(&default);
                format!("{word} {name}: not found, default {default} ({at})")
            }
            NeedStatus::Unknown => format!("{word} {name}: couldn't check ({at})"),
            NeedStatus::Unreadable => {
                if !grouped.insert((need.kind, need.call.as_str())) {
                    continue;
                }
                let places: Vec<&str> = needs
                    .iter()
                    .filter(|n| n.name.is_none() && n.kind == need.kind && n.call == need.call)
                    .map(|n| n.at.as_str())
                    .collect();
                format!(
                    "unreadable: {} ({})",
                    doc.scrub(&need.call),
                    locations(&places)
                )
            }
        };
        doc.line(line);
    }
}

fn scanned_line(scope: &str) -> String {
    format!("airbud scanned {scope} for the variables and connections that the code reads.")
}

/// The most places listed on one unreadable line.
const MAX_PLACES: usize = 8;

/// `path:line` places with each path written once, files in first-seen order.
fn locations(places: &[&str]) -> String {
    let mut files: Vec<(&str, Vec<&str>)> = Vec::new();
    for place in places {
        let (file, line) = place.rsplit_once(':').unwrap_or((place, ""));
        match files.iter_mut().find(|(f, _)| *f == file) {
            Some((_, lines)) => lines.push(line),
            None => files.push((file, vec![line])),
        }
    }
    let mut left = MAX_PLACES;
    let mut parts: Vec<String> = Vec::new();
    for (file, lines) in files {
        if left == 0 {
            break;
        }
        let shown = &lines[..lines.len().min(left)];
        left -= shown.len();
        parts.push(format!("{file}:{}", shown.join(", ")));
    }
    let mut out = parts.join(", ");
    if places.len() > MAX_PLACES {
        out.push_str(&format!(", +{} more", places.len() - MAX_PLACES));
    }
    out
}

fn events_section(doc: &mut Doc, cx: &DagContext, limits: &Limits) {
    let events = match &cx.bundle.events {
        Err(reason) => {
            doc.section(failed("events", reason));
            return;
        }
        Ok(events) => events,
    };
    let kept: Vec<&EventLog> = by_people(events).into_iter().take(limits.events).collect();
    if kept.is_empty() {
        return;
    }
    doc.section(format!("## Events ({} newest)", kept.len()));
    for event in kept {
        let mut words: Vec<String> = Vec::new();
        words.extend(event.when.map(|at| stamp(at, cx.tz)));
        words.push(event.event.clone());
        words.extend(event.task_id.clone());
        words.extend(
            event
                .owner
                .as_deref()
                .filter(|o| !o.is_empty())
                .map(|o| format!("by {o}")),
        );
        let mut line = words.join(" ");
        if let Some(extra) = event.extra.as_deref().filter(|x| !x.trim().is_empty()) {
            let extra = doc.scrub(&one_line(extra));
            line.push_str(&format!(" · {}", cut_chars(&extra, EXTRA_CUT)));
        }
        doc.line(line);
    }
}

fn failed(what: &str, reason: &str) -> String {
    format!("{what}: couldn't load ({reason})")
}

/// `path` relative to the deployed dags folder, or `None` outside it.
fn relative(path: &str, root: Option<&str>) -> Option<String> {
    let rest = path.strip_prefix(root?.trim_end_matches('/'))?;
    rest.strip_prefix('/').map(str::to_string)
}

fn stamp(at: DateTime<Utc>, tz: Tz) -> String {
    at.with_timezone(&tz).format("%m-%d %H:%M").to_string()
}

/// The time the screen shows the run at, from [`run_time`].
fn run_label(run: &DagRun, tz: Tz) -> String {
    run_time(run).map_or_else(|| run.dag_run_id.clone(), |at| stamp(at, tz))
}

fn ti_name(ti: &TaskInstance) -> String {
    if ti.map_index >= 0 {
        format!("{}[{}]", ti.task_id, ti.map_index)
    } else {
        ti.task_id.clone()
    }
}

fn finished(run: &DagRun) -> bool {
    matches!(run.state, RunState::Success | RunState::Failed)
}

fn took(run: &DagRun) -> Option<f64> {
    let (start, end) = (run.start_date?, run.end_date?);
    Some((end - start).num_milliseconds() as f64 / 1000.0)
}

fn finished_durations(runs: &[DagRun]) -> Vec<f64> {
    runs.iter()
        .filter(|r| finished(r))
        .filter_map(took)
        .collect()
}

/// The median of the task's successful durations.
fn usual_task(tis: &[TaskInstance], task_id: &str) -> Option<f64> {
    median(
        tis.iter()
            .filter(|t| t.task_id == task_id && t.state == TiState::Success)
            .filter_map(|t| t.duration)
            .collect(),
    )
}

fn median(mut values: Vec<f64>) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    Some(if values.len() % 2 == 1 {
        values[mid]
    } else {
        (values[mid - 1] + values[mid]) / 2.0
    })
}

/// Null, `""`, `[]` and `{}`.
fn is_empty(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Array(a) => a.is_empty(),
        Value::Object(o) => o.is_empty(),
        _ => false,
    }
}

fn plural(n: usize, word: &str) -> String {
    if n == 1 {
        word.to_string()
    } else {
        format!("{word}s")
    }
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn cut_chars(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text.to_string(),
    }
}

fn longest_run(text: &str, of: char) -> usize {
    let (mut longest, mut run) = (0, 0);
    for c in text.chars() {
        run = if c == of { run + 1 } else { 0 };
        longest = longest.max(run);
    }
    longest
}

fn floor_boundary(text: &str, mut at: usize) -> usize {
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chrono::{Duration, TimeZone};
    use serde_json::json;

    use super::*;
    use crate::airflow::types::{
        DagDetails, DagRun, EventLog, RunState, Task, TaskInstance, TiState,
    };
    use crate::logic::llm::needs::NeedKind;
    use crate::model::llm::{FailureDetail, TryLine, WaitReason};

    const FAILED_LOG: &str = include_str!("../../../tests/fixtures/v1/log_failed.txt");
    const ERROR_LINE: &str =
        "[2026-11-29T04:23:03.807+0000] {taskinstance.py:3310} ERROR - Task failed with exception";
    const DUPLICATE: &str = "ValueError: duplicate key value violates unique constraint";

    fn utc(day: u32, hour: u32, minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, day, hour, minute, 0)
            .unwrap()
    }

    /// A scheduled run whose data interval ends, and which starts, at `start`.
    fn run(id: &str, state: RunState, start: DateTime<Utc>, took_minutes: Option<i64>) -> DagRun {
        DagRun {
            dag_id: "reports_ingest".into(),
            dag_run_id: id.into(),
            logical_date: Some(start - Duration::days(1)),
            data_interval_start: Some(start - Duration::days(1)),
            data_interval_end: Some(start),
            start_date: Some(start),
            end_date: took_minutes.map(|m| start + Duration::minutes(m)),
            state,
            run_type: "scheduled".into(),
            external_trigger: Some(false),
            conf: Some(json!({})),
            note: None,
            last_scheduling_decision: None,
        }
    }

    fn ti(run: &str, task: &str, state: &str, duration: Option<f64>) -> TaskInstance {
        serde_json::from_value(json!({
            "dag_id": "reports_ingest", "dag_run_id": run, "task_id": task, "map_index": -1,
            "state": state, "try_number": 1, "duration": duration,
        }))
        .unwrap()
    }

    fn task(id: &str, down: &[&str], mapped: bool, rule: &str) -> Task {
        serde_json::from_value(json!({
            "task_id": id, "operator_name": "PythonOperator", "downstream_task_ids": down,
            "is_mapped": mapped, "trigger_rule": rule,
        }))
        .unwrap()
    }

    fn details() -> DagDetails {
        serde_json::from_value(json!({
            "dag_id": "reports_ingest", "is_paused": false,
            "fileloc": "/opt/airflow/dags/reports_ingest.py", "file_token": "t",
            "owners": ["data-eng"], "tags": [{"name": "reports"}],
            "schedule_interval": {"__type": "CronExpression", "value": "0 6 * * *"},
            "timetable_description": "At 06:00", "timezone": "UTC", "max_active_runs": 1,
            "last_parsed_time": "2026-11-30T08:58:00Z", "catchup": false,
            "dag_run_timeout": {"__type": "TimeDelta", "days": 0, "seconds": 7200, "microseconds": 0},
            "params": {"run_date": {
                "__class": "airflow.models.param.Param", "value": null, "description": null,
                "schema": {},
            }},
        }))
        .unwrap()
    }

    fn event(name: &str, task: Option<&str>, owner: Option<&str>, when: DateTime<Utc>) -> EventLog {
        EventLog {
            when: Some(when),
            task_id: task.map(str::to_string),
            run_id: None,
            map_index: None,
            try_number: None,
            event: name.into(),
            owner: owner.map(str::to_string),
            extra: None,
        }
    }

    fn try_line(n: u32, duration: f64, error: Option<&str>) -> TryLine {
        TryLine {
            try_number: n,
            state: TiState::Failed,
            duration: Some(duration),
            error: error.map(str::to_string),
        }
    }

    fn failed_load_rows(run: &str) -> TaskInstance {
        let mut failed = ti(run, "load_rows", "failed", Some(184.0));
        failed.try_number = 3;
        failed.max_tries = Some(2);
        failed.hostname = Some("ip-10-0-1-23".into());
        failed.rendered_fields = Some(json!({
            "sql": "INSERT INTO reports (id) VALUES (1)", "templates_dict": null, "op_args": [],
        }));
        failed
    }

    fn failure(run: &str, log: &str) -> FailureDetail {
        FailureDetail {
            run_id: run.into(),
            ti: failed_load_rows(run),
            tries: Ok(vec![
                try_line(1, 181.0, Some(DUPLICATE)),
                try_line(2, 182.0, Some(DUPLICATE)),
                try_line(3, 184.0, None),
            ]),
            log: Ok(log.into()),
            other_failed_map_indexes: vec![],
        }
    }

    /// r3 failed, r2 succeeded, r1 failed with the same error. `extract` is mapped and
    /// `load_rows` runs whatever `extract` did.
    fn bundle() -> LlmBundle {
        LlmBundle {
            dag_id: "reports_ingest".into(),
            version: Ok("2.10.1".into()),
            details: details(),
            tasks: Ok(vec![
                task("extract", &["load_rows"], true, "all_success"),
                task("load_rows", &["report"], false, "all_done"),
                task("report", &[], false, "all_success"),
            ]),
            runs: Ok(vec![
                run("r3", RunState::Failed, utc(30, 6, 0), Some(17)),
                run("r2", RunState::Success, utc(29, 6, 0), Some(21)),
                run("r1", RunState::Failed, utc(28, 6, 0), Some(41)),
            ]),
            tis: Ok(vec![
                ti("r3", "extract", "success", Some(60.0)),
                failed_load_rows("r3"),
                ti("r3", "report", "upstream_failed", None),
                ti("r2", "extract", "success", Some(50.0)),
                ti("r2", "load_rows", "success", Some(120.0)),
                ti("r2", "report", "success", Some(30.0)),
                ti("r1", "extract", "success", Some(55.0)),
                ti("r1", "load_rows", "failed", Some(200.0)),
                ti("r1", "report", "upstream_failed", None),
            ]),
            failures: vec![failure("r3", FAILED_LOG)],
            history_errors: HashMap::from([("r1".to_string(), DUPLICATE.to_string())]),
            waiting: vec![],
            warnings: Ok(vec![]),
            events: Ok(vec![
                event("clear", Some("load_rows"), Some("jsmith"), utc(30, 7, 12)),
                event(
                    "cli_task_run",
                    Some("load_rows"),
                    Some("airflow"),
                    utc(30, 6, 1),
                ),
                event("trigger", None, Some("jsmith"), utc(29, 14, 2)),
            ]),
            variables: Ok(vec!["slack_api_token".into()]),
            connections: Ok(vec!["reports_db".into()]),
            source: Ok("from airflow import DAG\n".into()),
        }
    }

    fn needs() -> Vec<Need> {
        let need = |kind, name: Option<&str>, default: Option<&str>, at: &str, call: &str| Need {
            kind,
            name: name.map(str::to_string),
            default: default.map(str::to_string),
            at: at.into(),
            call: call.into(),
            via: None,
        };
        vec![
            need(
                NeedKind::Variable,
                Some("environment"),
                Some("\"staging\""),
                "reports_ingest.py:5",
                "Variable.get(\"environment\", default_v",
            ),
            need(
                NeedKind::Variable,
                Some("reports_bucket"),
                None,
                "reports_ingest.py:6",
                "{{ var.value.reports_bucket",
            ),
            need(
                NeedKind::Variable,
                Some("slack_api_token"),
                None,
                "lib/alerts.py:3",
                "Variable.get(\"slack_api_token\")",
            ),
            need(
                NeedKind::Variable,
                None,
                None,
                "lib/db_helpers.py:7",
                "Variable.get(name)",
            ),
            need(
                NeedKind::Connection,
                Some("reports_db"),
                None,
                "lib/db_helpers.py:4",
                "postgres_conn_id=\"reports_db\"",
            ),
        ]
    }

    fn context<'a>(bundle: &'a LlmBundle, needs: &'a [Need]) -> DagContext<'a> {
        DagContext {
            bundle,
            instance: "demo",
            mwaa: false,
            tz: Tz::UTC,
            zone: "UTC",
            now: utc(30, 9, 12),
            web_url: Some("http://127.0.0.1:18080/dags/reports_ingest/grid"),
            local_root: Some("~/Peak/airbud/demo/dags"),
            remote_root: Some("/opt/airflow/dags"),
            local_file: Some("~/Peak/airbud/demo/dags/reports_ingest.py"),
            imports: &[],
            comparison: Some(Comparison::Differs),
            needs,
            scanned: Scanned::Local(3),
            import_error: None,
        }
    }

    fn text_with(bundle: &LlmBundle, limits: &Limits) -> String {
        let needs = needs();
        render_dag(&context(bundle, &needs), limits).text
    }

    fn text(bundle: &LlmBundle) -> String {
        text_with(bundle, &Limits::FULL)
    }

    fn line<'a>(text: &'a str, prefix: &str) -> &'a str {
        text.lines()
            .find(|l| l.starts_with(prefix))
            .unwrap_or_else(|| panic!("no line starting {prefix:?} in\n{text}"))
    }

    #[test]
    fn dag_summary_snapshot() {
        insta::assert_snapshot!(text(&bundle()));
    }

    #[test]
    fn header_names_dag_instance_version_and_zone() {
        let out = text(&bundle());
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines[0], "# reports_ingest · demo · Airflow 2.10.1");
        assert_eq!(
            lines[1],
            "airbud read this data from Airflow at 11-30 09:12 UTC and changed nothing. It has no source files. To see the code, open the paths below or ask the user."
        );
        assert_eq!(
            lines[2],
            "Paths: local ~/Peak/airbud/demo/dags/, deployed /opt/airflow/dags/"
        );
    }

    #[test]
    fn a_repeated_error_says_same() {
        let out = text(&bundle());
        assert!(
            line(&out, "| 11-30 06:00 |").ends_with(&format!("| {DUPLICATE} |")),
            "{out}"
        );
        assert!(line(&out, "| 11-28 06:00 |").ends_with("| same |"), "{out}");
    }

    #[test]
    fn empty_fields_are_left_out() {
        let out = text(&bundle());
        assert!(!out.contains("desc:"), "{out}");
        assert!(!out.contains("all_success"), "{out}");
        assert!(!out.contains("conf"), "{out}");
        assert!(!out.contains("templates_dict"), "{out}");

        let mut b = bundle();
        b.details.dag.description = Some("Loads the daily reports".into());
        assert!(text(&b).contains("\ndesc: Loads the daily reports\n"));
    }

    #[test]
    fn parts_that_failed_say_so_in_one_line() {
        let mut b = bundle();
        b.events = Err("Airflow refused".into());
        b.variables = Err("Forbidden".into());
        let out = text(&b);
        assert!(
            out.lines()
                .any(|l| l == "events: couldn't load (Airflow refused)"),
            "{out}"
        );
        assert!(
            out.contains("\nvariables: couldn't load (Forbidden)\n"),
            "{out}"
        );
        let vars: Vec<&str> = out.lines().filter(|l| l.starts_with("var ")).collect();
        assert_eq!(vars.len(), 3, "{out}");
        assert!(
            vars.iter().all(|l| l.contains(": couldn't check (")),
            "{out}"
        );
        assert!(
            out.contains("\nconn reports_db: found (lib/db_helpers.py:4)\n"),
            "{out}"
        );
        assert!(out.contains("\n## Runs (3 newest)\n"), "{out}");
    }

    #[test]
    fn every_failed_part_is_one_line() {
        let mut b = bundle();
        b.version = Err("timed out".into());
        b.tasks = Err("Forbidden".into());
        b.tis = Err("Forbidden".into());
        b.warnings = Err("Not found".into());
        b.source = Err("Not found".into());
        b.failures[0].tries = Err("Forbidden".into());
        b.failures[0].log = Err("timed out".into());
        let needs = needs();
        let mut cx = context(&b, &needs);
        cx.comparison = None;
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(out.starts_with("# reports_ingest · demo\n"), "{out}");
        for want in [
            "Airflow version: couldn't load (timed out)",
            "tasks: couldn't load (Forbidden)",
            "task instances: couldn't load (Forbidden)",
            "warnings: couldn't load (Not found)",
            "file: ~/Peak/airbud/demo/dags/reports_ingest.py (local copy, but airbud couldn't load the deployed source: Not found) · parsed 11-30 08:58",
            "tries: couldn't load (Forbidden)",
            "log: couldn't load (timed out)",
        ] {
            assert!(out.lines().any(|l| l == want), "no {want:?} in\n{out}");
        }
    }

    #[test]
    fn a_failed_deployed_source_is_said_once_on_the_file_line() {
        let mut b = bundle();
        b.source = Err("Not found".into());
        let needs = needs();
        let mut cx = context(&b, &needs);
        cx.comparison = None;
        let out = render_dag(&cx, &Limits::FULL).text;
        let file = line(&out, "file: ");
        assert_eq!(
            file,
            "file: ~/Peak/airbud/demo/dags/reports_ingest.py (local copy, but airbud couldn't load the deployed source: Not found) · parsed 11-30 08:58"
        );
        assert!(!out.contains("differs"), "{out}");
        assert!(
            !out.lines().any(|l| l.starts_with("deployed source")),
            "{out}"
        );
        cx.comparison = Some(Comparison::NoLocal);
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(line(&out, "file: ").contains("(no local copy)"), "{out}");
        assert!(
            out.lines()
                .any(|l| l == "deployed source: couldn't load (Not found)"),
            "{out}"
        );
    }

    #[test]
    fn the_file_line_names_the_local_path_in_full() {
        let out = text(&bundle());
        assert_eq!(
            line(&out, "file: "),
            "file: ~/Peak/airbud/demo/dags/reports_ingest.py (local differs from deployed) · parsed 11-30 08:58"
        );
    }

    #[test]
    fn without_a_local_copy_the_file_line_names_the_deployed_path_in_full() {
        let b = bundle();
        let needs = needs();
        let mut cx = context(&b, &needs);
        cx.comparison = Some(Comparison::NoLocal);
        cx.local_file = None;
        let out = render_dag(&cx, &Limits::FULL).text;
        assert_eq!(
            line(&out, "file: "),
            "file: /opt/airflow/dags/reports_ingest.py (no local copy) · parsed 11-30 08:58"
        );
        assert!(!out.contains("\nimports: "), "{out}");
    }

    #[test]
    fn a_need_ends_with_where_it_is_first_read() {
        let out = text(&bundle());
        assert_eq!(
            line(&out, "var environment: "),
            "var environment: not found, default \"staging\" (reports_ingest.py:5)"
        );
        assert_eq!(
            line(&out, "conn reports_db: "),
            "conn reports_db: found (lib/db_helpers.py:4)"
        );
        assert_eq!(
            line(&out, "unreadable: "),
            "unreadable: Variable.get(name) (lib/db_helpers.py:7)"
        );
    }

    fn need_at(kind: NeedKind, name: Option<&str>, at: &str, call: &str) -> Need {
        Need {
            kind,
            name: name.map(str::to_string),
            default: None,
            at: at.into(),
            call: call.into(),
            via: None,
        }
    }

    fn needs_lines(needs: &[Need]) -> Vec<String> {
        let b = bundle();
        let out = render_dag(&context(&b, needs), &Limits::FULL).text;
        let start = out.find("## Needs").expect("needs section");
        out[start..]
            .lines()
            .skip(1)
            .take_while(|l| !l.is_empty())
            .filter(|l| !l.starts_with("airbud scanned") && !l.contains("\" means that"))
            .map(str::to_string)
            .collect()
    }

    fn needs_block(needs: &[Need]) -> String {
        let b = bundle();
        let out = render_dag(&context(&b, needs), &Limits::FULL).text;
        let start = out.find("## Needs").expect("needs section");
        out[start..].split("\n\n").next().unwrap().to_string()
    }

    #[test]
    fn the_unreadable_sentence_appears_only_with_an_unreadable_line() {
        let readable = need_at(
            NeedKind::Variable,
            Some("v"),
            "d.py:1",
            "Variable.get(\"v\")",
        );
        let unreadable = need_at(NeedKind::Variable, None, "d.py:2", "Variable.get(k)");
        let sentence = "\"unreadable\" means that airbud could not tell which name the code uses.";
        let with = needs_block(&[readable.clone(), unreadable.clone()]);
        assert!(with.contains(sentence), "{with}");
        assert!(
            with.contains("\"not found\" means that the name is not in Airflow's list. It may still be in a secrets backend.\n"),
            "{with}"
        );
        let without = needs_block(&[readable]);
        assert!(!without.contains("unreadable"), "{without}");
    }

    fn schedule_line(zone: Option<&str>) -> String {
        let mut b = bundle();
        b.details = serde_json::from_value(json!({
            "dag_id": "reports_ingest", "is_paused": false,
            "fileloc": "/opt/airflow/dags/reports_ingest.py", "file_token": "t",
            "schedule_interval": {"__type": "CronExpression", "value": "0 9 * * *"},
            "timetable_description": "At 09:00", "timezone": zone,
        }))
        .unwrap();
        let needs = needs();
        let text = render_dag(&context(&b, &needs), &Limits::FULL).text;
        text.lines()
            .flat_map(|l| l.split(" · "))
            .find(|l| l.starts_with("schedule: "))
            .unwrap()
            .to_string()
    }

    #[test]
    fn the_schedule_names_the_dags_time_zone() {
        assert_eq!(
            schedule_line(Some("UTC")),
            "schedule: 0 9 * * * UTC (At 09:00)"
        );
        assert_eq!(
            schedule_line(Some("America/New_York")),
            "schedule: 0 9 * * * America/New_York (At 09:00)"
        );
        assert_eq!(schedule_line(None), "schedule: 0 9 * * * (At 09:00)");
    }

    /// The schedule line of a `0 9 * * *` DAG that reports `reported`, whose next
    /// data interval ends at `end`, with `runs`, shown in `display`.
    fn fired_schedule_line(
        reported: Option<&str>,
        end: DateTime<Utc>,
        runs: Vec<DagRun>,
        display: Tz,
    ) -> String {
        let mut b = bundle();
        b.details = serde_json::from_value(json!({
            "dag_id": "reports_ingest", "is_paused": false,
            "fileloc": "/opt/airflow/dags/reports_ingest.py", "file_token": "t",
            "schedule_interval": {"__type": "CronExpression", "value": "0 9 * * *"},
            "timetable_description": "At 09:00", "timezone": reported,
            "next_dagrun_data_interval_start": end - Duration::days(1),
            "next_dagrun_data_interval_end": end,
        }))
        .unwrap();
        b.runs = Ok(runs);
        let needs = needs();
        let cx = DagContext {
            tz: display,
            ..context(&b, &needs)
        };
        let text = render_dag(&cx, &Limits::FULL).text;
        text.lines()
            .flat_map(|l| l.split(" · "))
            .find(|l| l.starts_with("schedule: "))
            .unwrap()
            .to_string()
    }

    #[test]
    fn the_schedule_keeps_the_reported_zone_when_the_dag_fires_in_it() {
        let nine_in_los_angeles = utc(30, 17, 0);
        assert_eq!(
            fired_schedule_line(
                Some("America/Los_Angeles"),
                nine_in_los_angeles,
                vec![],
                Tz::UTC
            ),
            "schedule: 0 9 * * * America/Los_Angeles (At 09:00)"
        );
    }

    #[test]
    fn the_schedule_names_the_zone_a_dag_fires_in_when_airflow_reports_another() {
        let nine_in_los_angeles = utc(30, 17, 0);
        assert_eq!(
            fired_schedule_line(Some("UTC"), nine_in_los_angeles, vec![], Tz::UTC),
            "schedule: 0 9 * * * America/Los_Angeles (Airflow reports UTC) (At 09:00)"
        );
    }

    #[test]
    fn the_schedule_says_when_no_zone_fits_the_runs() {
        assert_eq!(
            fired_schedule_line(Some("UTC"), utc(30, 17, 17), vec![], Tz::UTC),
            "schedule: 0 9 * * * (no zone fits its runs) (At 09:00)"
        );
    }

    #[test]
    fn the_runs_and_the_display_zone_pick_between_zones_that_fit() {
        // 16:00 UTC on Nov 30 is 09:00 in Denver and in Phoenix. In October,
        // before Denver's clocks went back, it was 09:00 only in Phoenix
        let end = utc(30, 16, 0);
        let october: Vec<DagRun> = (20..23)
            .map(|day| {
                let at = Utc.with_ymd_and_hms(2026, 10, day, 16, 0, 0).unwrap();
                run(&format!("o{day}"), RunState::Success, at, Some(5))
            })
            .collect();
        let phoenix = "schedule: 0 9 * * * America/Phoenix (Airflow reports UTC) (At 09:00)";
        assert_eq!(
            fired_schedule_line(Some("UTC"), end, vec![], Tz::UTC),
            "schedule: 0 9 * * * America/Denver (Airflow reports UTC) (At 09:00)"
        );
        assert_eq!(
            fired_schedule_line(Some("UTC"), end, october, Tz::UTC),
            phoenix
        );
        assert_eq!(
            fired_schedule_line(Some("UTC"), end, vec![], chrono_tz::America::Phoenix),
            phoenix
        );
    }

    #[test]
    fn a_value_from_several_says_where_it_came_from() {
        let mut found = need_at(
            NeedKind::Connection,
            Some("reports_db"),
            "dag.py:135",
            "postgres_conn_id=CONN",
        );
        found.via = Some(crate::logic::llm::needs::Via {
            constant: "CONN".into(),
            index: 1,
            count: 2,
        });
        let mut missing = found.clone();
        missing.name = Some("other_db".into());
        missing.via.as_mut().unwrap().index = 2;
        assert_eq!(
            needs_lines(&[found, missing]),
            [
                "conn reports_db: found (1 of 2 values of CONN, dag.py:135)",
                "conn other_db: not found (2 of 2 values of CONN, dag.py:135)",
            ]
        );
    }

    #[test]
    fn repeated_unreadable_calls_share_one_line() {
        let call = "postgres_conn_id=conn_id";
        let needs: Vec<Need> = ["dag.py:135", "dag.py:241", "other.py:7", "dag.py:304"]
            .iter()
            .map(|at| need_at(NeedKind::Connection, None, at, call))
            .collect();
        assert_eq!(
            needs_lines(&needs),
            ["unreadable: postgres_conn_id=conn_id (dag.py:135, 241, 304, other.py:7)"]
        );

        let two = [
            need_at(NeedKind::Connection, None, "a.py:3", call),
            need_at(NeedKind::Connection, None, "b.py:7", call),
            need_at(NeedKind::Connection, None, "b.py:9", "get_connection(c)"),
        ];
        assert_eq!(
            needs_lines(&two),
            [
                "unreadable: postgres_conn_id=conn_id (a.py:3, b.py:7)",
                "unreadable: get_connection(c) (b.py:9)",
            ]
        );
    }

    #[test]
    fn a_single_unreadable_call_keeps_its_one_location() {
        let needs = [need_at(
            NeedKind::Connection,
            None,
            "libs/report.py:83",
            "postgres_conn_id=conn_id",
        )];
        assert_eq!(
            needs_lines(&needs),
            ["unreadable: postgres_conn_id=conn_id (libs/report.py:83)"]
        );
    }

    #[test]
    fn more_than_eight_places_are_capped() {
        let needs: Vec<Need> = (1..=11)
            .map(|i| {
                need_at(
                    NeedKind::Variable,
                    None,
                    &format!("dag.py:{i}"),
                    "Variable.get(k)",
                )
            })
            .collect();
        assert_eq!(
            needs_lines(&needs),
            ["unreadable: Variable.get(k) (dag.py:1, 2, 3, 4, 5, 6, 7, 8, +3 more)"]
        );
    }

    #[test]
    fn the_imports_line_follows_the_file_line() {
        let b = bundle();
        let needs = needs();
        let imports = vec!["lib/common.py".to_string(), "lib/db_helpers.py".to_string()];
        let mut cx = context(&b, &needs);
        cx.imports = &imports;
        let out = render_dag(&cx, &Limits::FULL).text;
        let lines: Vec<&str> = out.lines().collect();
        let at = lines.iter().position(|l| l.starts_with("file: ")).unwrap();
        assert_eq!(lines[at + 1], "imports: lib/common.py, lib/db_helpers.py");
    }

    #[test]
    fn no_imports_means_no_imports_line() {
        assert!(!text(&bundle()).contains("imports:"));
    }

    #[test]
    fn more_than_twenty_imports_are_counted_after_the_twentieth() {
        let b = bundle();
        let needs = needs();
        let imports: Vec<String> = (0..23).map(|i| format!("m{i}.py")).collect();
        let mut cx = context(&b, &needs);
        cx.imports = &imports;
        let out = render_dag(&cx, &Limits::FULL).text;
        let list = line(&out, "imports: ");
        assert!(list.contains("m19.py, +3 more"), "{list}");
        assert!(!list.contains("m20.py"), "{list}");
        cx.imports = &imports[..20];
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(line(&out, "imports: ").ends_with("m19.py"), "{out}");
    }

    #[test]
    fn needs_heading_says_what_was_scanned() {
        let b = bundle();
        let needs = needs();
        let mut cx = context(&b, &needs);
        cx.mwaa = true;
        cx.scanned = Scanned::DeployedOnly;
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(
            out.contains(concat!(
                "\n## Needs\n",
                "airbud scanned only the deployed DAG file for the variables and connections that the code reads.\n",
                "\"not found\" means that the name is not in Airflow's list. It may still be in Secrets Manager.\n",
            )),
            "{out}"
        );

        cx.needs = &[];
        cx.scanned = Scanned::Local(1);
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(
            out.contains(concat!(
                "\n## Needs\n",
                "airbud scanned 1 file for the variables and connections that the code reads.\n",
                "airbud found no variables or connections.\n",
            )),
            "{out}"
        );
        assert!(!out.contains("means that"), "{out}");

        cx.scanned = Scanned::Nothing;
        assert!(!render_dag(&cx, &Limits::FULL).text.contains("## Needs"));
    }

    fn log_naming(ids: &[&str]) -> String {
        ids.iter()
            .map(|id| format!("12:30:08 INFO Retrieving connection '{id}'\n"))
            .collect::<String>()
            + "12:32:19 ERROR Task failed with exception\n"
    }

    #[test]
    fn a_connection_named_in_a_failure_log_gets_a_line() {
        let mut b = bundle();
        b.failures = vec![failure("r3", &log_naming(&["db_main"]))];
        b.connections = Ok(vec!["db_main".into(), "reports_db".into()]);
        let out = text(&b);
        assert!(
            out.contains("\nconn db_main: found (seen in the 11-30 06:00 log)\n"),
            "{out}"
        );
        // Among the other conn lines, by name.
        assert!(out.find("conn db_main").unwrap() < out.find("conn reports_db").unwrap());

        b.connections = Ok(vec!["reports_db".into()]);
        assert!(
            text(&b).contains("\nconn db_main: not found (seen in the 11-30 06:00 log)\n"),
            "{}",
            text(&b)
        );

        b.connections = Err("Forbidden".into());
        assert!(
            text(&b).contains("\nconn db_main: couldn't check (seen in the 11-30 06:00 log)\n"),
            "{}",
            text(&b)
        );
    }

    #[test]
    fn a_connection_the_code_scan_lists_gets_no_second_line() {
        let mut b = bundle();
        b.failures = vec![failure("r3", &log_naming(&["reports_db"]))];
        let out = text(&b);
        assert_eq!(out.matches("conn reports_db").count(), 1, "{out}");
        assert!(!out.contains("seen in the"), "{out}");
    }

    #[test]
    fn the_newest_failure_log_names_a_shared_connection() {
        let mut b = bundle();
        b.failures = vec![
            failure("r3", &log_naming(&["db_main"])),
            failure("r1", &log_naming(&["db_main"])),
        ];
        let out = text(&b);
        assert_eq!(out.matches("conn db_main").count(), 1, "{out}");
        assert!(out.contains("(seen in the 11-30 06:00 log)"), "{out}");
        assert!(!out.contains("seen in the 11-28 06:00 log"), "{out}");
    }

    #[test]
    fn logged_connections_replace_the_found_nothing_sentence() {
        let mut b = bundle();
        b.failures = vec![failure("r3", &log_naming(&["db_main"]))];
        let needs = [];
        let cx = context(&b, &needs);
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(!out.contains("found no variables or connections"), "{out}");
        assert!(
            out.contains("conn db_main: not found (seen in the 11-30 06:00 log)"),
            "{out}"
        );
        assert!(out.contains("\"not found\" means"), "{out}");
    }

    #[test]
    fn a_connection_in_the_part_of_a_log_the_trim_drops_is_still_named() {
        let mut lines: Vec<String> = (1..=500)
            .map(|n| format!("12:30:{:02} INFO step {n}", n % 60))
            .collect();
        lines[19] = "12:30:20 INFO Retrieving connection 'x'".into();
        lines.push("12:40:00 ERROR Task failed with exception".into());
        let log = lines.join("\n");
        let mut b = bundle();
        b.failures = vec![failure("r3", &log)];
        let out = text(&b);
        assert!(!out.contains("Retrieving connection 'x'"), "{out}");
        assert!(
            out.contains("conn x: not found (seen in the 11-30 06:00 log)"),
            "{out}"
        );
    }

    #[test]
    fn logged_connections_show_a_needs_section_when_nothing_was_scanned() {
        let mut b = bundle();
        b.failures = vec![failure("r3", &log_naming(&["db_main"]))];
        let needs = [];
        let mut cx = context(&b, &needs);
        cx.scanned = Scanned::Nothing;
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(
            out.contains(concat!(
                "\n## Needs\n",
                "airbud found these connections in the failure logs.\n",
                "\"not found\" means"
            )),
            "{out}"
        );
        assert!(!out.contains("airbud scanned"), "{out}");
        assert!(
            out.contains("conn db_main: not found (seen in the 11-30 06:00 log)"),
            "{out}"
        );
    }

    #[test]
    fn no_runs_says_so() {
        let mut b = bundle();
        b.runs = Ok(vec![]);
        b.tis = Ok(vec![]);
        b.failures = vec![];
        b.history_errors.clear();
        let out = text(&b);
        assert!(
            out.contains("\n## Runs\nThis DAG has no runs yet.\n"),
            "{out}"
        );
        assert!(!out.contains("## Failure"), "{out}");
    }

    /// Runs newest first, one an hour going back from 12-01 07:00.
    fn hourly(states: &[(RunState, i64)]) -> Vec<DagRun> {
        let newest = Utc.with_ymd_and_hms(2026, 12, 1, 7, 0, 0).unwrap();
        states
            .iter()
            .enumerate()
            .map(|(i, (state, minutes))| {
                let start = newest - Duration::hours(i as i64);
                run(&format!("h{i}"), state.clone(), start, Some(*minutes))
            })
            .collect()
    }

    fn runs_bundle(runs: Vec<DagRun>) -> LlmBundle {
        let mut b = bundle();
        b.runs = Ok(runs);
        b.tis = Ok(vec![]);
        b.failures = vec![];
        b.history_errors = HashMap::new();
        b
    }

    fn table_rows(out: &str) -> Vec<&str> {
        out.lines()
            .skip_while(|l| !l.starts_with("|---"))
            .skip(1)
            .take_while(|l| l.starts_with('|'))
            .collect()
    }

    #[test]
    fn a_long_success_streak_folds_into_one_row() {
        let mut states: Vec<(RunState, i64)> =
            (0..24).map(|i| (RunState::Success, 4 + i % 3)).collect();
        states[5].1 = 3;
        let out = text(&runs_bundle(hourly(&states)));
        assert_eq!(
            table_rows(&out),
            ["| 12-01 07:00 → 11-30 08:00 | success ×24 | 3m–6m | | |"],
            "{out}"
        );
    }

    #[test]
    fn a_manual_run_is_labelled_when_it_was_triggered() {
        let at = Utc.with_ymd_and_hms(2026, 11, 25, 14, 0, 0).unwrap();
        let mut manual = run("m", RunState::Success, at, Some(1));
        manual.run_type = "manual".into();
        manual.logical_date = Some(at);
        // Airflow gives a manual run the last finished interval
        manual.data_interval_start = Some(Utc.with_ymd_and_hms(2026, 10, 2, 10, 0, 0).unwrap());
        manual.data_interval_end = Some(Utc.with_ymd_and_hms(2026, 11, 2, 10, 0, 0).unwrap());
        let out = text(&runs_bundle(vec![manual]));
        assert_eq!(
            table_rows(&out),
            ["| 11-25 14:00 manual | success | 1m | | |"],
            "{out}"
        );
        assert!(out.contains("last success 11-25 14:00"), "{out}");
    }

    #[test]
    fn downstream_tasks_are_listed_upstream_first() {
        let mut b = bundle();
        // Airflow keeps downstream ids in a set, so their order changes between parses
        b.tasks = Ok(vec![
            task(
                "get_sites",
                &["lfda_merge__1", "lfda_merge", "concat_month"],
                false,
                "all_success",
            ),
            task("concat_month", &["lfda_merge"], true, "all_success"),
            task("lfda_merge", &["lfda_merge__1"], true, "all_success"),
            task("lfda_merge__1", &[], true, "all_success"),
        ]);
        let out = text(&b);
        assert_eq!(
            line(&out, "get_sites "),
            "get_sites PythonOperator → concat_month, lfda_merge, lfda_merge__1"
        );
    }

    #[test]
    fn a_folded_row_of_manual_runs_says_manual() {
        let mut runs = hourly(&vec![(RunState::Success, 4); 3]);
        for run in &mut runs {
            run.run_type = "manual".into();
            run.logical_date = run.start_date;
        }
        let out = text(&runs_bundle(runs));
        assert_eq!(
            table_rows(&out),
            ["| 12-01 07:00 → 12-01 05:00 manual | success ×3 | 4m | | |"],
            "{out}"
        );
    }

    #[test]
    fn manual_and_scheduled_successes_fold_apart() {
        let mut runs = hourly(&vec![(RunState::Success, 4); 6]);
        for run in &mut runs[..3] {
            run.run_type = "manual".into();
            run.logical_date = run.start_date;
        }
        let out = text(&runs_bundle(runs));
        assert_eq!(
            table_rows(&out),
            [
                "| 12-01 07:00 → 12-01 05:00 manual | success ×3 | 4m | | |",
                "| 12-01 04:00 → 12-01 02:00 | success ×3 | 4m | | |",
            ],
            "{out}"
        );
    }

    #[test]
    fn a_streak_of_two_stays_as_two_rows() {
        let states = [
            (RunState::Success, 4),
            (RunState::Success, 4),
            (RunState::Failed, 4),
        ];
        let out = text(&runs_bundle(hourly(&states)));
        let rows = table_rows(&out);
        assert_eq!(rows.len(), 3, "{out}");
        assert!(rows.iter().all(|r| !r.contains('×')), "{out}");
    }

    #[test]
    fn a_failure_breaks_a_streak() {
        let mut states = vec![(RunState::Success, 4); 3];
        states.push((RunState::Failed, 4));
        states.extend(vec![(RunState::Success, 5); 4]);
        let out = text(&runs_bundle(hourly(&states)));
        let rows = table_rows(&out);
        assert_eq!(rows.len(), 3, "{out}");
        assert_eq!(
            rows[0],
            "| 12-01 07:00 → 12-01 05:00 | success ×3 | 4m | | |"
        );
        assert!(rows[1].contains("| failed |"), "{out}");
        assert_eq!(
            rows[2],
            "| 12-01 03:00 → 12-01 00:00 | success ×4 | 5m | | |"
        );
    }

    #[test]
    fn other_states_keep_their_own_rows() {
        let mut states = vec![(RunState::Running, 4), (RunState::Queued, 4)];
        states.extend(vec![(RunState::Success, 4); 3]);
        let out = text(&runs_bundle(hourly(&states)));
        let rows = table_rows(&out);
        assert_eq!(rows.len(), 3, "{out}");
        assert!(rows[0].contains("| running |"), "{out}");
        assert!(rows[1].contains("| queued |"), "{out}");
        assert!(rows[2].contains("success ×3"), "{out}");
    }

    #[test]
    fn same_resolves_across_a_folded_row() {
        let mut b = runs_bundle(hourly(&[
            (RunState::Failed, 4),
            (RunState::Success, 4),
            (RunState::Success, 4),
            (RunState::Success, 4),
            (RunState::Failed, 4),
        ]));
        b.history_errors = HashMap::from([
            ("h0".to_string(), DUPLICATE.to_string()),
            ("h4".to_string(), DUPLICATE.to_string()),
        ]);
        let out = text(&b);
        let rows = table_rows(&out);
        assert_eq!(rows.len(), 3, "{out}");
        assert!(rows[0].ends_with(&format!("| {DUPLICATE} |")), "{out}");
        assert!(rows[1].contains("success ×3"), "{out}");
        assert!(rows[2].ends_with("| same |"), "{out}");
    }

    fn waiting_line(reasons: &[(&str, &str)]) -> String {
        let mut b = bundle();
        let mut runs = b.runs.clone().unwrap();
        runs.insert(0, run("r4", RunState::Running, utc(30, 9, 0), None));
        b.runs = Ok(runs);
        b.waiting = vec![WaitReason {
            task_id: "t".into(),
            reasons: Ok(reasons
                .iter()
                .map(|(n, r)| (n.to_string(), r.to_string()))
                .collect()),
        }];
        let out = text(&b);
        line(&out, "waiting:").to_string()
    }

    const UPSTREAM: &str = "Task's trigger rule 'all_success' requires all upstream tasks to have succeeded, but found 1 non-success(es). upstream_states=_UpstreamTIStates(success=0, skipped=0, failed=0, upstream_failed=0, removed=0, done=0, success_setup=0, skipped_setup=0), upstream_task_ids={'up'}";

    #[test]
    fn an_upstream_wait_names_the_upstream_task() {
        let got = waiting_line(&[
            ("Task Instance State", "Task is in the 'None' state."),
            ("Trigger Rule", UPSTREAM),
        ]);
        assert_eq!(got, "waiting: t waits for up");
    }

    #[test]
    fn several_upstream_tasks_keep_the_sets_order() {
        let reason = UPSTREAM.replace("{'up'}", "{\"b\", 'a'}");
        let got = waiting_line(&[("Trigger Rule", &reason)]);
        assert_eq!(got, "waiting: t waits for b, a");
    }

    #[test]
    fn other_reasons_follow_after_a_dot() {
        let got = waiting_line(&[
            ("Trigger Rule", UPSTREAM),
            ("Pool Slots Available", "no open slots"),
        ]);
        assert_eq!(
            got,
            "waiting: t waits for up · Pool Slots Available: no open slots"
        );
    }

    #[test]
    fn other_reasons_alone_keep_the_colon_form() {
        let got = waiting_line(&[("Pool Slots Available", "none"), ("Dagrun Running", "no")]);
        assert_eq!(
            got,
            "waiting: t: Pool Slots Available: none · Dagrun Running: no"
        );
    }

    #[test]
    fn the_state_reason_is_kept_when_alone() {
        let got = waiting_line(&[("Task Instance State", "Task is in the 'None' state.")]);
        assert_eq!(
            got,
            "waiting: t: Task Instance State: Task is in the 'None' state."
        );
    }

    #[test]
    fn an_unparseable_trigger_rule_is_kept_verbatim() {
        let got = waiting_line(&[
            ("Task Instance State", "Task is in the 'None' state."),
            ("Trigger Rule", "upstream_task_ids=oops"),
        ]);
        assert_eq!(got, "waiting: t: Trigger Rule: upstream_task_ids=oops");
    }

    #[test]
    fn running_now_lists_running_and_waiting_tasks() {
        let mut b = bundle();
        let mut runs = b.runs.clone().unwrap();
        runs.insert(0, run("r4", RunState::Running, utc(30, 9, 0), None));
        b.runs = Ok(runs);
        let mut running = ti("r4", "load_rows", "running", None);
        running.start_date = Some(utc(30, 9, 7));
        b.tis.as_mut().unwrap().push(running);
        b.waiting = vec![WaitReason {
            task_id: "report".into(),
            reasons: Ok(vec![(
                "Trigger Rule".into(),
                "upstream tasks have not succeeded".into(),
            )]),
        }];
        let out = text(&b);
        assert!(
            out.contains("\n## Running now: 11-30 09:00 · 12m so far (usual 21m)\n"),
            "{out}"
        );
        assert!(
            out.contains("\nrunning: load_rows 5m so far (usual 2m)\n"),
            "{out}"
        );
        assert!(
            out.contains("\nwaiting: report: Trigger Rule: upstream tasks have not succeeded\n"),
            "{out}"
        );
        assert_eq!(line(&out, "## Runs ("), "## Runs (4 newest)");
        assert!(line(&out, "last success ").ends_with(" · failing since 11-30 06:00"));
    }

    #[test]
    fn noise_events_are_left_out() {
        let out = text(&bundle());
        assert!(!out.contains("cli_task_run"), "{out}");
        assert!(
            out.contains("\n11-30 07:12 clear load_rows by jsmith\n"),
            "{out}"
        );
    }

    #[test]
    fn events_without_an_owner_drop_by() {
        let mut b = bundle();
        b.events = Ok(vec![event("trigger", None, None, utc(29, 14, 2))]);
        assert!(text(&b).contains("\n11-29 14:02 trigger\n"));
    }

    #[test]
    fn secrets_in_free_text_are_redacted_and_counted() {
        let mut b = bundle();
        let secret =
            "[2026-11-29T04:23:03.800+0000] {x.py:1} INFO - connecting with password=hunter2";
        b.failures[0].log = Ok(FAILED_LOG.replace(ERROR_LINE, &format!("{secret}\n{ERROR_LINE}")));
        let needs = needs();
        let rendered = render_dag(&context(&b, &needs), &Limits::FULL);
        let out = rendered.text;
        assert!(
            out.contains("\n04:23:03 INFO connecting with password=***\n"),
            "{out}"
        );
        assert!(!out.contains("hunter2"), "{out}");
        assert!(
            out.lines()
                .nth(1)
                .unwrap()
                .ends_with(" airbud hid 1 secret.")
        );
        assert_eq!(rendered.redactions, 1);
        assert!(
            out.contains("\nvar slack_api_token: found (lib/alerts.py:3)\n"),
            "{out}"
        );
    }

    #[test]
    fn secrets_inside_values_are_redacted() {
        let mut b = bundle();
        b.failures[0].ti.rendered_fields =
            Some(json!({"sql": "CREATE USER x WITH password='hunter2'"}));
        b.details.params.insert(
            "opts".into(),
            json!({"__class": "airflow.models.param.Param", "value": "password=hunter2"}),
        );
        b.runs.as_mut().unwrap()[0].conf = Some(json!({"args": "--password=hunter2"}));
        let mut trigger = event("trigger", None, Some("jsmith"), utc(30, 8, 0));
        trigger.extra = Some(r#"{"conf": "{\"password\": \"hunter2\"}"}"#.into());
        b.events.as_mut().unwrap().insert(0, trigger);
        let needs = needs();
        let rendered = render_dag(&context(&b, &needs), &Limits::FULL);
        let out = &rendered.text;
        assert!(!out.contains("hunter2"), "{out}");
        assert!(
            out.contains("\nrendered: sql=\"CREATE USER x WITH password='***'\"\n"),
            "{out}"
        );
        assert!(out.contains("\nparams: opts=\"password=***\", "), "{out}");
        assert!(
            out.contains(" · conf {\"args\":\"--password=***\"}\n"),
            "{out}"
        );
        assert!(
            out.contains(r#"trigger by jsmith · {"conf": "{\"password\": \"***\"}"}"#),
            "{out}"
        );
        assert_eq!(rendered.redactions, 4);
        assert!(
            out.lines()
                .nth(1)
                .unwrap()
                .ends_with(" airbud hid 4 secrets.")
        );
    }

    #[test]
    fn secret_defaults_and_unreadable_calls_are_redacted() {
        let mut b = bundle();
        b.variables = Ok(vec![]);
        let need = |name: Option<&str>, default: Option<&str>, call: &str| Need {
            kind: NeedKind::Variable,
            name: name.map(str::to_string),
            default: default.map(str::to_string),
            at: "dag.py:3".into(),
            call: call.into(),
            via: None,
        };
        let needs = vec![
            need(
                Some("environment"),
                Some("\"Bearer abc123\""),
                "Variable.get(\"environment\", defau",
            ),
            need(
                Some("slack_api_token"),
                Some("\"xoxb-123\""),
                "Variable.get(\"slack_api_token\", d",
            ),
            need(None, None, "Variable.get(k, \"AKIAABCDEFGHIJKLMNOP\")"),
        ];
        let rendered = render_dag(&context(&b, &needs), &Limits::FULL);
        let out = &rendered.text;
        assert!(
            out.contains("\nvar environment: not found, default \"Bearer ***\" (dag.py:3)\n"),
            "{out}"
        );
        assert!(
            out.contains("\nvar slack_api_token: not found, default *** (dag.py:3)\n"),
            "{out}"
        );
        assert!(
            out.contains("\nunreadable: Variable.get(k, \"***\") (dag.py:3)\n"),
            "{out}"
        );
        assert!(!out.contains("xoxb"), "{out}");
        assert_eq!(rendered.redactions, 3);
    }

    #[test]
    fn the_task_line_counts_tries_out_of_the_allowed_total() {
        let out = text(&bundle());
        assert_eq!(
            line(&out, "task: "),
            "task: try 3 of 3 · 3m04s (usual 2m) · host ip-10-0-1-23"
        );
        let mut b = bundle();
        b.failures[0].ti.max_tries = None;
        let out = text(&b);
        assert_eq!(
            line(&out, "task: "),
            "task: try 3 · 3m04s (usual 2m) · host ip-10-0-1-23"
        );
    }

    #[test]
    fn runs_with_no_failure_say_so() {
        let mut b = bundle();
        for run in b.runs.as_mut().unwrap() {
            run.state = RunState::Success;
        }
        b.failures = vec![];
        b.history_errors.clear();
        let out = text(&b);
        assert_eq!(line(&out, "## Runs ("), "## Runs (3 newest)");
        assert_eq!(
            line(&out, "last success "),
            "last success 11-30 06:00 · no failed runs"
        );
        assert!(!out.contains("## Failure"), "{out}");
    }

    #[test]
    fn rendered_fields_are_cut_at_2_kb() {
        let mut b = bundle();
        b.failures[0].ti.rendered_fields = Some(json!({"sql": "x".repeat(5000)}));
        let out = text(&b);
        let rendered = line(&out, "rendered: ");
        assert!(rendered.ends_with("xxx (cut at 2 KB)"), "{rendered}");
        assert!(rendered.len() < 2100, "{}", rendered.len());
    }

    #[test]
    fn a_current_import_error_shows_its_trace() {
        let b = bundle();
        let needs = needs();
        let error = ImportError {
            filename: "/opt/airflow/dags/reports_ingest.py".into(),
            stack_trace: [
                "Traceback (most recent call last):",
                "  File \"<frozen importlib._bootstrap>\", line 241, in _call_with_frames_removed",
                "  File \"/opt/airflow/dags/reports_ingest.py\", line 2, in <module>",
                "    import nope",
                "ModuleNotFoundError: No module named 'nope'",
            ]
            .join("\n"),
            timestamp: Some(utc(30, 8, 58)),
        };
        let mut cx = context(&b, &needs);
        cx.import_error = Some(&error);
        let out = render_dag(&cx, &Limits::FULL).text;
        assert!(
            out.contains("\nimport error, recorded 11-30 08:58:\n```\n"),
            "{out}"
        );
        assert!(
            out.contains("\n  reports_ingest.py:2 in <module>\n"),
            "{out}"
        );
        assert!(
            out.contains("\nModuleNotFoundError: No module named 'nope'\n"),
            "{out}"
        );

        let tail = Limits {
            trace_tail: Some(1),
            ..Limits::FULL
        };
        let out = render_dag(&cx, &tail).text;
        assert!(
            out.contains("```\n… 4 lines\nModuleNotFoundError: No module named 'nope'\n```"),
            "{out}"
        );
    }

    #[test]
    fn limits_cut_what_they_name() {
        let mut b = bundle();
        b.tasks = Ok(vec![
            task("a", &["b"], false, "all_success"),
            task("b", &["c"], false, "all_success"),
            task("c", &["load_rows"], false, "all_success"),
            task("load_rows", &["report"], false, "all_success"),
            task("report", &[], false, "all_success"),
        ]);
        let limits = Limits {
            history_errors: 0,
            events: 1,
            rendered_names_only: true,
            tasks_near_failure_only: true,
            trimmed: true,
            ..Limits::FULL
        };
        let out = text_with(&b, &limits);
        assert!(out.contains("\nb PythonOperator → c\n"), "{out}");
        assert!(!out.contains("\na PythonOperator"), "{out}");
        assert!(
            out.contains("\nreport PythonOperator\n… 1 more task\n"),
            "{out}"
        );
        assert!(
            line(&out, "| 11-28 06:00 |").ends_with("| load_rows | |"),
            "{out}"
        );
        assert!(out.contains("clear load_rows by jsmith"), "{out}");
        assert!(!out.contains("trigger by jsmith"), "{out}");
        assert_eq!(line(&out, "rendered: "), "rendered: sql");
        assert!(
            out.lines()
                .nth(1)
                .unwrap()
                .ends_with(" airbud cut parts of this text to fit in 32 KB.")
        );
    }

    #[test]
    fn each_focus_run_log_has_its_own_keep() {
        let mut log = vec!["host1".to_string()];
        log.extend(
            (0..30)
                .map(|i| format!("[2026-11-29T04:23:03.{i:03}+0000] {{x.py:1}} INFO - step {i}")),
        );
        log.push(ERROR_LINE.into());
        log.push(DUPLICATE.into());
        let log = log.join("\n");
        let mut b = bundle();
        b.failures = vec![failure("r3", &log), failure("r1", &log)];
        b.history_errors.clear();
        let limits = Limits {
            logs: [
                trim::FULL,
                Keep {
                    head: 0,
                    tail: 10,
                    every_error_block: true,
                },
            ],
            ..Limits::FULL
        };
        let out = text_with(&b, &limits);
        let (newest, second) = out.split_once("## Failure: 11-28 06:00").unwrap();
        assert!(!newest.contains("… 20 lines"), "{out}");
        assert!(second.contains("\n… 20 lines\n"), "{out}");
        assert!(
            second.contains("\nrun: data 11-27 06:00 → 11-28 06:00\n"),
            "{out}"
        );
    }

    fn broken_file_with(
        local_file: Option<&str>,
        imports: &[String],
        local_exists: bool,
    ) -> String {
        let answer = LlmBrokenFile {
            filename: "/opt/airflow/dags/broken_dag.py".into(),
            version: Ok("2.10.1".into()),
            variables: Ok(vec![]),
            connections: Ok(vec![]),
        };
        let error = ImportError {
            filename: "/opt/airflow/dags/broken_dag.py".into(),
            stack_trace: "Traceback (most recent call last):\nNameError: x".into(),
            timestamp: Some(utc(30, 8, 58)),
        };
        let needs = [Need {
            kind: NeedKind::Variable,
            name: Some("v".into()),
            default: None,
            at: "lib/a.py:3".into(),
            call: "Variable.get(\"v\")".into(),
            via: None,
        }];
        render_broken_file(&FileContext {
            answer: &answer,
            import_error: &error,
            instance: "demo",
            mwaa: false,
            tz: chrono_tz::UTC,
            zone: "UTC",
            now: utc(30, 9, 0),
            local_root: local_file.map(|_| "~/dags"),
            remote_root: Some("/opt/airflow/dags"),
            local_file,
            imports,
            local_exists,
            needs: &needs,
            scanned: Scanned::Local(2),
        })
        .text
    }

    #[test]
    fn a_broken_file_names_its_local_path_imports_and_where_needs_are_read() {
        let imports = vec!["lib/a.py".to_string()];
        let out = broken_file_with(Some("~/dags/broken_dag.py"), &imports, true);
        assert!(
            out.contains(
                "file: ~/dags/broken_dag.py (local copy) · recorded 11-30 08:58\nimports: lib/a.py\ntrace:\n"
            ),
            "{out}"
        );
        assert!(out.contains("var v: not found (lib/a.py:3)\n"), "{out}");
    }

    #[test]
    fn a_broken_file_without_a_local_copy_names_the_deployed_path() {
        let out = broken_file_with(None, &[], false);
        assert!(
            out.contains("file: /opt/airflow/dags/broken_dag.py (no local copy) · recorded"),
            "{out}"
        );
        assert!(!out.contains("imports:"), "{out}");
    }

    #[test]
    fn broken_file_summary() {
        let answer = LlmBrokenFile {
            filename: "/opt/airflow/dags/broken_dag.py".into(),
            version: Ok("2.10.1".into()),
            variables: Ok(vec![]),
            connections: Ok(vec![]),
        };
        let error = ImportError {
            filename: "/opt/airflow/dags/broken_dag.py".into(),
            stack_trace: [
                "Traceback (most recent call last):",
                "  File \"/opt/airflow/dags/broken_dag.py\", line 2, in <module>",
                "    import module_that_does_not_exist",
                "ModuleNotFoundError: No module named 'module_that_does_not_exist'",
                "password=hunter2hunter2",
            ]
            .join("\n"),
            timestamp: Some(utc(30, 8, 58)),
        };
        let cx = FileContext {
            answer: &answer,
            import_error: &error,
            instance: "demo",
            mwaa: false,
            tz: chrono_tz::UTC,
            zone: "UTC",
            now: utc(30, 9, 0),
            local_root: None,
            remote_root: Some("/opt/airflow/dags"),
            local_file: None,
            imports: &[],
            local_exists: false,
            needs: &[],
            scanned: Scanned::DeployedOnly,
        };
        let out = render_broken_file(&cx);
        let text = &out.text;
        assert_eq!(
            text.lines().next().unwrap(),
            "# broken_dag.py · demo · Airflow 2.10.1"
        );
        assert!(text.contains("\n## Import error\n"), "{text}");
        assert!(
            text.contains(
                "file: /opt/airflow/dags/broken_dag.py (no local copy) · recorded 11-30 08:58\n"
            ),
            "{text}"
        );
        assert!(text.contains("\ntrace:\n```\n"), "{text}");
        assert!(text.contains("broken_dag.py:2 in <module>"), "{text}");
        assert!(
            text.contains("ModuleNotFoundError: No module named 'module_that_does_not_exist'"),
            "{text}"
        );
        assert!(
            text.contains("\n## Needs\nairbud scanned only the deployed DAG file for"),
            "{text}"
        );
        assert!(!text.contains("## Runs"), "{text}");
        assert!(!text.contains("hunter2hunter2"), "{text}");
        assert_eq!(out.redactions, 1, "{text}");
        assert!(
            text.lines()
                .nth(1)
                .unwrap()
                .contains(" airbud hid 1 secret.")
        );
    }

    /// `blocks` tracebacks of 10 frames each, then the last one ending in `exception`.
    fn big_log(blocks: usize, exception: &str) -> String {
        let mut lines = vec!["host1".to_string()];
        for i in 0..=blocks {
            lines.push(format!(
                "[2026-11-29T04:23:03.000+0000] {{x.py:1}} INFO - block {i}"
            ));
            lines.push("Traceback (most recent call last):".into());
            for j in 0..10 {
                lines.push(format!(
                    "  File \"/opt/airflow/dags/m{i}.py\", line {j}, in step_{j}"
                ));
                lines.push(format!("    call_{i}_{j}()"));
            }
            lines.push(if i == blocks {
                exception.to_string()
            } else {
                format!("ValueError: earlier problem {i}")
            });
        }
        lines.join("\n")
    }

    #[test]
    fn a_small_summary_is_not_trimmed() {
        let b = bundle();
        let needs = needs();
        let cx = context(&b, &needs);
        let capped = render_dag_capped(&cx);
        assert_eq!(capped, render_dag(&cx, &Limits::FULL));
        assert!(
            !capped
                .text
                .contains("airbud cut parts of this text to fit in 32 KB.")
        );
    }

    #[test]
    fn the_ladder_only_tightens() {
        let rungs = ladder();
        assert_eq!(rungs.len(), 9);
        assert_eq!(rungs[0], Limits::FULL);
        assert!(rungs[1..].iter().all(|r| r.trimmed));
        assert_eq!(rungs[3].logs[1].tail, 10);
        assert_eq!(rungs[4].logs[0].tail, 10);
        assert_eq!(rungs[7].trace_tail, Some(20));
        assert!(!rungs[8].logs[0].every_error_block);
        assert!(!rungs[8].logs[1].every_error_block);
    }

    #[test]
    fn big_logs_are_cut_first() {
        let mut b = bundle();
        b.failures = vec![
            failure("r3", &big_log(100, "ValueError: newest boom")),
            failure("r1", &big_log(100, "ValueError: second boom")),
        ];
        let needs = needs();
        let cx = context(&b, &needs);
        assert!(render_dag(&cx, &Limits::FULL).text.len() > MAX_BYTES);
        let out = render_dag_capped(&cx).text;
        assert!(out.len() <= MAX_BYTES, "{} bytes", out.len());
        assert!(
            out.contains("airbud cut parts of this text to fit in 32 KB."),
            "{out}"
        );
        assert!(out.contains("ValueError: newest boom"), "{out}");
        assert!(out.contains("ValueError: second boom"), "{out}");
        assert!(!out.contains("cut at 32 KB"), "{out}");
    }

    #[test]
    fn a_long_line_before_the_error_keeps_the_traceback() {
        let big = format!(
            "[2026-11-29T04:23:03.700+0000] {{x.py:1}} INFO - Response: {}",
            "y".repeat(50_000)
        );
        let mut b = bundle();
        b.failures[0].log = Ok(FAILED_LOG.replace(ERROR_LINE, &format!("{big}\n{ERROR_LINE}")));
        let needs = needs();
        let out = render_dag_capped(&context(&b, &needs)).text;
        assert!(out.len() <= MAX_BYTES, "{} bytes", out.len());
        assert!(!out.contains("cut at 32 KB"), "{out}");
        let (_, failure) = out.split_once("## Failure:").unwrap();
        assert!(failure.contains("INFO Response: yyy"), "{out}");
        assert!(failure.contains("y (cut at 2 KB)\n"), "{out}");
        assert!(
            failure.contains("  lib/db_helpers.py:2 in insert_rows\n"),
            "{out}"
        );
        assert!(failure.contains(&format!("\n{DUPLICATE}\n")), "{out}");
    }

    /// `lines` INFO lines with a library traceback after every `every`th.
    fn huge_log(lines: usize, every: usize) -> String {
        let mut out = vec!["host1".to_string()];
        for i in 0..lines {
            out.push(format!(
                "[2026-11-29T04:23:03.000+0000] {{x.py:1}} INFO - line {i} key: value"
            ));
            if i % every == every - 1 {
                out.push("[2026-11-29T04:23:03.000+0000] {x.py:1} ERROR - row failed".into());
                out.push("Traceback (most recent call last):".into());
                for j in 0..10 {
                    out.push(format!(
                        "  File \"/usr/lib/python3/site-packages/m.py\", line {j}, in f{j}"
                    ));
                    out.push(format!("    call_{j}()"));
                }
                out.push(format!("ValueError: row {i} bad"));
            }
        }
        out.join("\n")
    }

    #[test]
    fn a_capped_render_of_two_100k_line_logs_is_quick() {
        let log = huge_log(100_000, 500);
        let mut b = bundle();
        b.failures = (0..2)
            .map(|i| {
                let mut f = failure("r3", &log);
                f.ti.task_id = format!("t{i}");
                f
            })
            .collect();
        let needs = needs();
        let cx = context(&b, &needs);
        let started = std::time::Instant::now();
        let out = render_dag_capped(&cx).text;
        let took = started.elapsed();
        assert!(out.len() <= MAX_BYTES, "{} bytes", out.len());
        assert!(
            out.contains("airbud cut parts of this text to fit in 32 KB."),
            "{out}"
        );
        let (newest, _) = out.split_once("## Failure: 11-30 06:00 · t1").unwrap();
        assert!(newest.contains("\nValueError: row 99999 bad\n"), "{out}");
        if !cfg!(debug_assertions) {
            assert!(took.as_secs_f64() < 0.5, "{took:?}");
        }
    }

    #[test]
    fn huge_rendered_fields_go_to_names_only() {
        let mut b = bundle();
        b.failures = (0..6)
            .map(|i| {
                let mut f = failure("r3", FAILED_LOG);
                f.ti.task_id = format!("load_{i}");
                let big = "x".repeat(2048);
                f.ti.rendered_fields = Some(json!({"a": big, "b": big, "c": big, "d": big}));
                f
            })
            .collect();
        let needs = needs();
        let cx = context(&b, &needs);
        assert!(render_dag(&cx, &Limits::FULL).text.len() > MAX_BYTES);
        let out = render_dag_capped(&cx).text;
        assert!(out.len() <= MAX_BYTES, "{} bytes", out.len());
        assert!(out.contains("\nrendered: a, b, c, d\n"), "{out}");
        assert!(!out.contains("xxxxxxxx"), "{out}");
    }

    #[test]
    fn last_resort_cuts_the_end() {
        let b = bundle();
        let needs: Vec<Need> = (0..3000)
            .map(|i| Need {
                kind: NeedKind::Variable,
                name: Some(format!("variable_number_{i}")),
                default: None,
                at: format!("lib/many.py:{i}"),
                call: format!("Variable.get(\"variable_number_{i}\")"),
                via: None,
            })
            .collect();
        let cx = context(&b, &needs);
        let out = render_dag_capped(&cx).text;
        assert!(out.len() <= MAX_BYTES, "{} bytes", out.len());
        assert!(
            out.ends_with("… cut at 32 KB"),
            "{}",
            &out[out.len() - 200..]
        );
        assert!(out.contains(DUPLICATE), "{out}");
        assert!(out.contains("airbud cut parts of this text to fit in 32 KB."));
    }

    /// The lines that open or close a fence.
    fn fences(text: &str) -> Vec<&str> {
        text.lines()
            .filter(|l| l.len() >= 3 && l.bytes().all(|b| b == b'`'))
            .collect()
    }

    #[test]
    fn a_fence_is_longer_than_any_backtick_run_inside_it() {
        let mut b = bundle();
        let md =
            "[2026-11-29T04:23:03.700+0000] {x.py:1} INFO - model said:\n```sql\nselect 1\n```";
        b.failures[0].log = Ok(FAILED_LOG.replace(ERROR_LINE, &format!("{md}\n{ERROR_LINE}")));
        let out = text(&b);
        let log = line(&out, "log, try 3 ");
        let (_, after) = out.split_once(&format!("{log}\n````\n")).unwrap();
        let (body, _) = after.split_once("\n````\n").unwrap();
        assert!(body.contains("\n```sql\nselect 1\n```\n"), "{out}");
        assert!(body.contains(DUPLICATE), "{out}");

        let mut doc = Doc::default();
        doc.block(&["a `b` ``c`` ````` d".to_string()]);
        assert_eq!(doc.text, "``````\na `b` ``c`` ````` d\n``````\n");
        let mut doc = Doc::default();
        doc.block(&["plain".to_string()]);
        assert_eq!(doc.text, "```\nplain\n```\n");
    }

    /// One traceback of `frames` frames in the dags folder.
    fn deep_trace(frames: usize) -> String {
        let mut lines = vec!["Traceback (most recent call last):".to_string()];
        for i in 0..frames {
            lines.push(format!(
                "  File \"/opt/airflow/dags/reports_ingest.py\", line {i}, in step_{i}"
            ));
            lines.push(format!("    call_number_{i}()"));
        }
        lines.push("ValueError: deep".into());
        lines.join("\n")
    }

    #[test]
    fn the_end_cut_closes_an_open_fence() {
        let mut b = bundle();
        let log = format!("host1\n{ERROR_LINE}\n{}", deep_trace(1000));
        b.failures[0].log = Ok(log);
        let needs = needs();
        let out = render_dag_capped(&context(&b, &needs)).text;
        assert!(out.len() <= MAX_BYTES, "{} bytes", out.len());
        assert!(
            out.ends_with("\n```\n… cut at 32 KB"),
            "{}",
            &out[out.len() - 200..]
        );
        assert_eq!(fences(&out).len() % 2, 0, "{out}");
    }

    #[test]
    fn a_huge_broken_file_is_cut_at_32_kb() {
        let answer = LlmBrokenFile {
            filename: "/opt/airflow/dags/reports_ingest.py".into(),
            version: Ok("2.10.1".into()),
            variables: Ok(vec![]),
            connections: Ok(vec![]),
        };
        let error = ImportError {
            filename: "/opt/airflow/dags/reports_ingest.py".into(),
            stack_trace: deep_trace(1000),
            timestamp: None,
        };
        let cx = FileContext {
            answer: &answer,
            import_error: &error,
            instance: "demo",
            mwaa: false,
            tz: chrono_tz::UTC,
            zone: "UTC",
            now: utc(30, 9, 0),
            local_root: None,
            remote_root: Some("/opt/airflow/dags"),
            local_file: None,
            imports: &[],
            local_exists: false,
            needs: &[],
            scanned: Scanned::Nothing,
        };
        let out = render_broken_file(&cx).text;
        assert!(out.len() <= MAX_BYTES, "{} bytes", out.len());
        assert!(
            out.ends_with("\n```\n… cut at 32 KB"),
            "{}",
            &out[out.len() - 200..]
        );
        assert!(
            out.lines()
                .nth(1)
                .unwrap()
                .ends_with(" airbud cut parts of this text to fit in 32 KB.")
        );
    }

    #[test]
    fn a_long_error_cell_is_cut_at_2_kb() {
        let mut b = bundle();
        let long = format!("ValueError: {}", "z".repeat(50_000));
        b.history_errors.insert("r1".into(), long);
        let out = text(&b);
        let row = line(&out, "| 11-28 06:00 |");
        assert!(row.ends_with("z (cut at 2 KB) |"), "{row}");
        assert!(row.len() < 2048 + 100, "{}", row.len());
    }

    const LOG_STAMP: &str = "[2026-11-29T04:23:03.700+0000] {x.py:1} INFO - ";

    /// `head`, then `pad`, then the URL with its password, then a tail that keeps
    /// the line over 2 KB once hidden. `shown` is how `head` reads in the text, after
    /// a log stamp is shortened: byte 2048 of the shown line falls inside the password.
    fn straddling_password(head: &str, shown: &str) -> String {
        let url = "postgresql://bob:hunter2hunter2@db:5432/x";
        let pad = 2046 - shown.len() - "postgresql://bob:hu".len();
        format!("{head}{}{url}{}", "x".repeat(pad), "y".repeat(3000))
    }

    fn one_line_key() -> String {
        format!(
            "-----BEGIN RSA PRIVATE KEY-----{}-----END RSA PRIVATE KEY-----",
            "QUJD".repeat(750)
        )
    }

    fn broken_file_text(trace: &str) -> String {
        let answer = LlmBrokenFile {
            filename: "/opt/airflow/dags/reports_ingest.py".into(),
            version: Ok("2.10.1".into()),
            variables: Ok(vec![]),
            connections: Ok(vec![]),
        };
        let error = ImportError {
            filename: "/opt/airflow/dags/reports_ingest.py".into(),
            stack_trace: trace.into(),
            timestamp: None,
        };
        let cx = FileContext {
            answer: &answer,
            import_error: &error,
            instance: "demo",
            mwaa: false,
            tz: chrono_tz::UTC,
            zone: "UTC",
            now: utc(30, 9, 0),
            local_root: None,
            remote_root: Some("/opt/airflow/dags"),
            local_file: None,
            imports: &[],
            local_exists: false,
            needs: &[],
            scanned: Scanned::Nothing,
        };
        render_broken_file(&cx).text
    }

    fn chained_trace(first_exception: &str) -> String {
        [
            "Traceback (most recent call last):",
            "  File \"/opt/airflow/dags/reports_ingest.py\", line 1, in <module>",
            "    first()",
            first_exception,
            "",
            "During handling of the above exception, another exception occurred:",
            "",
            "Traceback (most recent call last):",
            "  File \"/opt/airflow/dags/reports_ingest.py\", line 9, in second_step",
            "    second()",
            "ValueError: final boom",
        ]
        .join("\n")
    }

    #[test]
    fn a_password_across_the_2_kb_point_is_hidden_in_a_log() {
        let mut b = bundle();
        let line = straddling_password(&format!("{LOG_STAMP}db: "), "04:23:03 INFO db: ");
        b.failures[0].log = Ok(FAILED_LOG.replace(ERROR_LINE, &format!("{line}\n{ERROR_LINE}")));
        let out = text(&b);
        assert!(!out.contains("hun"), "{out}");
        assert!(out.contains("INFO db: xxx"), "{out}");
        assert!(out.contains("bob:***@ (cut at 2 KB)\n"), "{out}");
        assert!(out.contains(DUPLICATE), "{out}");
    }

    #[test]
    fn a_one_line_private_key_over_2_kb_leaves_the_traceback() {
        let mut b = bundle();
        let line = format!("{LOG_STAMP}key: {}", one_line_key());
        b.failures[0].log = Ok(FAILED_LOG.replace(ERROR_LINE, &format!("{line}\n{ERROR_LINE}")));
        let out = text(&b);
        assert!(!out.contains("QUJDQUJD"), "{out}");
        assert!(out.contains("INFO key: ***"), "{out}");
        let (_, failure) = out.split_once("## Failure:").unwrap();
        assert!(
            failure.contains("  lib/db_helpers.py:2 in insert_rows\n"),
            "{out}"
        );
        assert!(failure.contains(&format!("\n{DUPLICATE}\n")), "{out}");
    }

    #[test]
    fn a_password_across_the_2_kb_point_is_hidden_in_an_import_trace() {
        let last = straddling_password("ValueError: db: ", "ValueError: db: ");
        let trace = chained_trace("RuntimeError: first").replace("ValueError: final boom", &last);
        let out = broken_file_text(&trace);
        assert!(!out.contains("hunt"), "{out}");
        assert!(out.contains("ValueError: db: xxx"), "{out}");
        assert!(out.contains(" (cut at 2 KB)\n"), "{out}");
        assert!(out.contains("reports_ingest.py:9 in second_step"), "{out}");
    }

    #[test]
    fn a_one_line_private_key_over_2_kb_leaves_an_import_trace() {
        let trace = chained_trace(&format!("RuntimeError: {}", one_line_key()));
        let out = broken_file_text(&trace);
        assert!(!out.contains("QUJDQUJD"), "{out}");
        assert!(out.contains("RuntimeError: ***"), "{out}");
        assert!(out.contains("reports_ingest.py:9 in second_step"), "{out}");
        assert!(out.contains("ValueError: final boom"), "{out}");
    }
}
