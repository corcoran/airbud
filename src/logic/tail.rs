//! The instance's `tail_command`: its placeholders, and the values the open task fills in.

use chrono::{DateTime, SecondsFormat, Utc};

use crate::airflow::client::TiKey;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TailTemplate {
    parts: Vec<Part>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    Field(Field),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    DagId,
    RunId,
    TaskId,
    Try,
    MapIndex,
    Hostname,
    LogPath,
    Start,
    Environment,
    Region,
}

impl Field {
    fn named(name: &str) -> Option<Field> {
        Some(match name {
            "dag_id" => Field::DagId,
            "run_id" => Field::RunId,
            "task_id" => Field::TaskId,
            "try" => Field::Try,
            "map_index" => Field::MapIndex,
            "hostname" => Field::Hostname,
            "log_path" => Field::LogPath,
            "start" => Field::Start,
            "environment" => Field::Environment,
            "region" => Field::Region,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Field::DagId => "dag_id",
            Field::RunId => "run_id",
            Field::TaskId => "task_id",
            Field::Try => "try",
            Field::MapIndex => "map_index",
            Field::Hostname => "hostname",
            Field::LogPath => "log_path",
            Field::Start => "start",
            Field::Environment => "environment",
            Field::Region => "region",
        }
    }

    fn mwaa_only(self) -> bool {
        matches!(self, Field::Environment | Field::Region)
    }

    /// The value, or the placeholder's name when the open task has none.
    fn value(self, v: &TailValues) -> Result<String, FillError> {
        Ok(match self {
            Field::DagId => v.dag_id.to_string(),
            Field::RunId => v.run_id.to_string(),
            Field::TaskId => v.task_id.to_string(),
            Field::Try => v.try_number.to_string(),
            Field::MapIndex => v.map_index.to_string(),
            Field::Hostname => v
                .hostname
                .ok_or(FillError::Missing("hostname"))?
                .to_string(),
            Field::LogPath => v.log_path.to_string(),
            Field::Start => v
                .start
                .ok_or(FillError::Missing("start"))?
                .to_rfc3339_opts(SecondsFormat::Secs, true),
            Field::Environment => v.environment.to_string(),
            Field::Region => v.region.to_string(),
        })
    }
}

/// Why a template could not be filled, with the placeholder's name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillError {
    /// The open task has no value for it.
    Missing(&'static str),
    /// Its value could act as an option or is not a plain host name.
    Unsafe(&'static str),
}

/// What the open task gives the placeholders.
pub struct TailValues<'a> {
    pub dag_id: &'a str,
    pub run_id: &'a str,
    pub task_id: &'a str,
    pub try_number: u32,
    pub map_index: i64,
    pub hostname: Option<&'a str>,
    pub log_path: &'a str,
    pub start: Option<DateTime<Utc>>,
    pub environment: &'a str,
    pub region: &'a str,
}

impl TailTemplate {
    /// `{name}` is a placeholder and `{{` `}}` are literal braces. The error reads
    /// after "tail_command ". `{environment}` and `{region}` need `mwaa`.
    pub fn parse(text: &str, mwaa: bool) -> Result<TailTemplate, String> {
        if text.trim().is_empty() {
            return Err("is empty".into());
        }
        let mut parts = Vec::new();
        let mut literal = String::new();
        let mut chars = text.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '{' if chars.next_if_eq(&'{').is_some() => literal.push('{'),
                '}' if chars.next_if_eq(&'}').is_some() => literal.push('}'),
                '}' => return Err("has a } with no {. Write }} for a literal brace".into()),
                '{' => {
                    let mut name = String::new();
                    loop {
                        match chars.next() {
                            Some('}') => break,
                            Some(c) => name.push(c),
                            None => {
                                return Err(
                                    "has a { with no }. Write {{ for a literal brace".into()
                                );
                            }
                        }
                    }
                    let field = Field::named(&name)
                        .ok_or_else(|| format!("has an unknown placeholder {{{name}}}"))?;
                    if field.mwaa_only() && !mwaa {
                        return Err(format!("uses {{{name}}}, which only MWAA instances have"));
                    }
                    if !literal.is_empty() {
                        parts.push(Part::Text(std::mem::take(&mut literal)));
                    }
                    parts.push(Part::Field(field));
                }
                c => literal.push(c),
            }
        }
        if !literal.is_empty() {
            parts.push(Part::Text(literal));
        }
        Ok(TailTemplate { parts })
    }

    /// The command with each value in single quotes. Every value must also be
    /// plain (see `is_plain`): ssh hands its words to a second shell on the
    /// worker, which reads them without these quotes, and a program can read a
    /// quoted word that starts with `-` as an option.
    pub fn fill(&self, values: &TailValues) -> Result<String, FillError> {
        let mut out = String::new();
        for part in &self.parts {
            match part {
                Part::Text(text) => out.push_str(text),
                Part::Field(field) => {
                    let value = field.value(values)?;
                    let safe = match field {
                        Field::MapIndex => true,
                        Field::Hostname => is_host_name(&value),
                        _ => is_plain(&value),
                    };
                    if !safe {
                        return Err(FillError::Unsafe(field.name()));
                    }
                    out.push('\'');
                    out.push_str(&value.replace('\'', r"'\''"));
                    out.push('\'');
                }
            }
        }
        Ok(out)
    }
}

/// Letters, digits and `_ . ~ : + = / -`, starting with neither `-` nor `~`. A shell
/// gives none of these a meaning there, so a value reads the same quoted or not.
/// Airflow's default rules keep DAG, task and run IDs to these characters.
fn is_plain(value: &str) -> bool {
    value.starts_with(|c: char| {
        c.is_alphanumeric() || matches!(c, '_' | '.' | '/' | ':' | '+' | '=')
    }) && value
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '~' | ':' | '+' | '=' | '/' | '-'))
}

fn is_host_name(value: &str) -> bool {
    value.starts_with(|c: char| c.is_ascii_alphanumeric())
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// The log path in the log's `Could not read served logs` line: what follows
/// `/log/` in the URL Airflow could not reach.
pub fn served_log_path(lines: &[String]) -> Option<String> {
    let line = crate::logic::traceback::airflow_messages(lines)
        .iter()
        .find(|l| l.starts_with("*** Could not read served logs"))?;
    let (_, after) = line.split_once("/log/")?;
    let path: String = after
        .chars()
        .take_while(|c| !c.is_whitespace() && !matches!(c, '\'' | '"' | ')'))
        .collect();
    (!path.is_empty()).then_some(path)
}

/// Airflow's default log path for one try. The MWAA CloudWatch handler writes
/// `_` for every `:`, so its stream names do too.
pub fn default_log_path(key: &TiKey, try_number: u32, mwaa: bool) -> String {
    let mapped = key
        .map_index
        .map_or(String::new(), |i| format!("map_index={i}/"));
    let path = format!(
        "dag_id={}/run_id={}/task_id={}/{mapped}attempt={try_number}.log",
        key.dag_id, key.run_id, key.task_id
    );
    if mwaa { path.replace(':', "_") } else { path }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn values() -> TailValues<'static> {
        TailValues {
            dag_id: "d",
            run_id: "scheduled__2026-12-01T20:30:00+00:00",
            task_id: "t",
            try_number: 2,
            map_index: -1,
            hostname: Some("ip-10-0-0-1"),
            log_path: "dag_id=d/run_id=r/task_id=t/attempt=2.log",
            start: Some(Utc.with_ymd_and_hms(2026, 12, 1, 20, 30, 5).unwrap()),
            environment: "env",
            region: "us-east-1",
        }
    }

    fn args(template: &str, values: &TailValues) -> Vec<String> {
        let filled = TailTemplate::parse(template, true)
            .unwrap()
            .fill(values)
            .unwrap();
        shell_words::split(&filled).unwrap()
    }

    #[test]
    fn fills_each_placeholder_with_one_shell_argument() {
        let template = "x {dag_id} {run_id} {task_id} {try} {map_index} {hostname} {log_path} {start} {environment} {region}";
        assert_eq!(
            args(template, &values()),
            vec![
                "x",
                "d",
                "scheduled__2026-12-01T20:30:00+00:00",
                "t",
                "2",
                "-1",
                "ip-10-0-0-1",
                "dag_id=d/run_id=r/task_id=t/attempt=2.log",
                "2026-12-01T20:30:05Z",
                "env",
                "us-east-1",
            ]
        );
    }

    #[test]
    fn values_with_shell_characters_are_refused() {
        for run_id in [
            "a b'; rm -rf ~; 'c",
            "a b",
            "a'b",
            "a\"b",
            "a;b",
            "a$b",
            "a`b",
            "a|b",
            "a&b",
            "a(b",
            "a<b",
            "a{b,c}",
            "a*b",
            "a?b",
            "a[b]",
            "a\\b",
            "a\nb",
            "a#b",
            "~root",
        ] {
            let values = TailValues { run_id, ..values() };
            let filled = TailTemplate::parse("echo {run_id}", true)
                .unwrap()
                .fill(&values);
            assert_eq!(filled, Err(FillError::Unsafe("run_id")), "{run_id:?}");
        }
    }

    #[test]
    fn double_braces_are_literal_braces() {
        let filled = TailTemplate::parse("awk '{{print $1}}' {task_id}", true)
            .unwrap()
            .fill(&values())
            .unwrap();
        assert!(filled.starts_with("awk '{print $1}' "), "{filled}");
    }

    #[test]
    fn parse_errors() {
        let parse = TailTemplate::parse;
        assert_eq!(parse("  ", true), Err("is empty".into()));
        assert_eq!(
            parse("tail {regoin}", true),
            Err("has an unknown placeholder {regoin}".into())
        );
        assert_eq!(
            parse("x {region}", false),
            Err("uses {region}, which only MWAA instances have".into())
        );
        assert_eq!(
            parse("x {environment}", false),
            Err("uses {environment}, which only MWAA instances have".into())
        );
        assert_eq!(
            parse("x {dag_id", true),
            Err("has a { with no }. Write {{ for a literal brace".into())
        );
        assert_eq!(
            parse("x }", true),
            Err("has a } with no {. Write }} for a literal brace".into())
        );
    }

    #[test]
    fn a_missing_value_is_named_only_when_used() {
        let values = TailValues {
            hostname: None,
            start: None,
            ..values()
        };
        let fill = |t: &str| TailTemplate::parse(t, true).unwrap().fill(&values);
        assert_eq!(fill("ssh {hostname}"), Err(FillError::Missing("hostname")));
        assert_eq!(fill("x {start}"), Err(FillError::Missing("start")));
        assert!(fill("x {dag_id}").is_ok());
    }

    #[test]
    fn a_host_name_that_is_not_a_plain_host_name_is_refused() {
        let fill = |hostname: &str| {
            let values = TailValues {
                hostname: Some(hostname),
                ..values()
            };
            TailTemplate::parse("ssh {hostname}", true)
                .unwrap()
                .fill(&values)
        };
        let unsafe_host = Err(FillError::Unsafe("hostname"));
        assert_eq!(fill("-oProxyCommand=touch x"), unsafe_host);
        assert_eq!(fill("a b"), unsafe_host);
        assert_eq!(fill("h;id"), unsafe_host);
        assert_eq!(fill(""), unsafe_host);
        assert!(fill("ip-10-0-0-1.ec2.internal").is_ok());
    }

    #[test]
    fn a_value_that_starts_with_a_dash_is_refused() {
        let values = TailValues {
            run_id: "-x",
            ..values()
        };
        let fill = |t: &str, v: &TailValues| TailTemplate::parse(t, true).unwrap().fill(v);
        assert_eq!(
            fill("echo {run_id}", &values),
            Err(FillError::Unsafe("run_id"))
        );
        assert_eq!(fill("echo {map_index}", &values), Ok("echo '-1'".into()));
    }

    #[test]
    fn plain_values_are_single_quoted() {
        let filled = TailTemplate::parse("echo {run_id} {dag_id}", true)
            .unwrap()
            .fill(&TailValues {
                dag_id: "données_.v2-x",
                ..values()
            });
        assert_eq!(
            filled,
            Ok("echo 'scheduled__2026-12-01T20:30:00+00:00' 'données_.v2-x'".into())
        );
    }

    #[test]
    fn served_log_path_reads_the_timeout_form() {
        let lines = vec![
            "ip-10-109-16-221.ec2.internal".to_string(),
            "*** Could not read served logs: HTTPConnectionPool(host='ip-10-109-16-221.ec2.internal', port=8793): Max retries exceeded with url: /log/dag_id=ncp_historical_daily_pipeline/run_id=scheduled__2026-12-01T20_30_00+00_00/task_id=query_daily_ncp_api/attempt=1.log (Caused by ConnectTimeoutError(<urllib3.connection.HTTPConnection object at 0x7fe23cf3ee90>, 'Connection to ip-10-109-16-221.ec2.internal timed out. (connect timeout=5)'))".into(),
        ];
        assert_eq!(
            served_log_path(&lines).as_deref(),
            Some(
                "dag_id=ncp_historical_daily_pipeline/run_id=scheduled__2026-12-01T20_30_00+00_00/task_id=query_daily_ncp_api/attempt=1.log"
            )
        );
    }

    #[test]
    fn served_log_path_reads_the_quoted_url_form() {
        let lines = vec![
            "*** Could not read served logs: Client error '403 FORBIDDEN' for url 'http://ip-10-0-0-1:8793/log/dag_id=d/run_id=r/task_id=t/attempt=1.log'".to_string(),
        ];
        assert_eq!(
            served_log_path(&lines).as_deref(),
            Some("dag_id=d/run_id=r/task_id=t/attempt=1.log")
        );
    }

    #[test]
    fn served_log_path_is_none_without_that_line() {
        let lines = vec!["host".to_string(), "*** Reading remote log".into()];
        assert_eq!(served_log_path(&lines), None);
    }

    #[test]
    fn served_log_path_ignores_task_output() {
        let lines = crate::logic::traceback::tests::task_output_with_a_served_logs_line();
        assert_eq!(served_log_path(&lines), None);
    }

    #[test]
    fn served_log_path_reads_past_the_failed_cloudwatch_block() {
        let lines = crate::logic::traceback::tests::mwaa_cloudwatch_and_worker_failed();
        assert_eq!(
            served_log_path(&lines).as_deref(),
            Some("dag_id=d/run_id=r/task_id=t/attempt=1.log")
        );
    }

    #[test]
    fn default_log_path_swaps_colons_only_on_mwaa() {
        let mut key = TiKey {
            dag_id: "d".into(),
            run_id: "scheduled__2026-12-01T20:30:00+00:00".into(),
            task_id: "t".into(),
            map_index: None,
        };
        assert_eq!(
            default_log_path(&key, 1, true),
            "dag_id=d/run_id=scheduled__2026-12-01T20_30_00+00_00/task_id=t/attempt=1.log"
        );
        assert_eq!(
            default_log_path(&key, 1, false),
            "dag_id=d/run_id=scheduled__2026-12-01T20:30:00+00:00/task_id=t/attempt=1.log"
        );
        key.map_index = Some(3);
        assert_eq!(
            default_log_path(&key, 1, false),
            "dag_id=d/run_id=scheduled__2026-12-01T20:30:00+00:00/task_id=t/map_index=3/attempt=1.log"
        );
    }
}
