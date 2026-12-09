//! Grouping, naming and offering the MWAA environments that `discover` finds.

use std::collections::{BTreeMap, HashSet};

use anyhow::Context;
use serde::Deserialize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    pub arn: String,
    pub name: String,
    pub region: String,
    pub airflow_version: String,
    pub status: String,
    pub profile: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Existing {
    pub names: Vec<String>,
    /// (environment, region) of each `mwaa` instance already in the config.
    pub mwaa: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Offer {
    Yes { older: bool },
    AlreadyInConfig,
    Airflow3,
    Status(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub arn: String,
    pub environment: String,
    pub region: String,
    pub airflow_version: String,
    pub instance_name: String,
    pub aws_profile: Option<String>,
    pub found_by: Vec<String>,
    pub offer: Offer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialSource {
    /// The standard AWS chain, which checks exported keys before any profile.
    DefaultChain,
    /// Only the profile's own entry in the AWS files.
    ProfileFiles,
}

/// `DefaultChain` only for `default` when the AWS files name no profile, the case where
/// `profile_names` falls back to `default`. Any other profile reads only the files, so exported
/// keys can't answer for it and have their results credited to the wrong profile.
pub fn credential_source(config: &str, credentials: &str, profile: &str) -> CredentialSource {
    if profile == "default" && named_profiles(config, credentials).is_empty() {
        CredentialSource::DefaultChain
    } else {
        CredentialSource::ProfileFiles
    }
}

/// Profile names from `~/.aws/config` then `~/.aws/credentials`, in file order, without repeats.
/// Falls back to `default` when neither file names a profile.
pub fn profile_names(config: &str, credentials: &str) -> Vec<String> {
    let mut names = named_profiles(config, credentials);
    if names.is_empty() {
        names.push("default".to_string());
    }
    names
}

fn named_profiles(config: &str, credentials: &str) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for (text, is_config) in [(config, true), (credentials, false)] {
        for line in text.lines() {
            let line = line.trim();
            let Some(header) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) else {
                continue;
            };
            let header = header.trim();
            let name = if !is_config {
                header
            } else if header == "default" {
                "default"
            } else if let Some(rest) = header.strip_prefix("profile ") {
                rest.trim()
            } else {
                continue;
            };
            if !name.is_empty() && !names.iter().any(|n| n == name) {
                names.push(name.to_string());
            }
        }
    }
    names
}

#[derive(Debug, Deserialize, Default)]
struct ExistingFile {
    instances: Option<Vec<ExistingInstance>>,
}

#[derive(Debug, Deserialize, Default)]
struct ExistingInstance {
    name: Option<String>,
    kind: Option<String>,
    environment: Option<String>,
    region: Option<String>,
}

/// Reads only the names and MWAA targets from a config file. Unlike `Config::from_yaml`, it does
/// not check passwords or environment variables.
pub fn existing_from_yaml(text: &str) -> anyhow::Result<Existing> {
    let has_content = text
        .lines()
        .map(str::trim)
        .any(|line| !line.is_empty() && !line.starts_with('#') && line != "---" && line != "...");
    let file: ExistingFile = serde_saphyr::from_str(if has_content { text } else { "{}" })
        .context("The config file isn't valid YAML for airbud")?;
    let mut existing = Existing::default();
    for instance in file.instances.unwrap_or_default() {
        if let Some(name) = instance.name {
            existing.names.push(name);
        }
        if instance.kind.as_deref() == Some("mwaa")
            && let (Some(environment), Some(region)) = (instance.environment, instance.region)
        {
            existing.mwaa.push((environment, region));
        }
    }
    Ok(existing)
}

/// The `aws_profile` to write for an environment. `None` only when `default` found it and
/// `AWS_PROFILE` is unset or `default`. Otherwise `default` if it found it, else the first profile.
pub fn choose_profile(found_by: &[String], aws_profile_env: Option<&str>) -> Option<String> {
    if found_by.iter().any(|p| p == "default") {
        let chain_is_default = matches!(aws_profile_env, None | Some("default"));
        return if chain_is_default {
            None
        } else {
            Some("default".to_string())
        };
    }
    found_by.first().cloned()
}

fn major_minor(version: &str) -> Option<(u32, u32)> {
    let mut parts = version.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    Some((major, minor))
}

fn offer_for(found: &Found, existing: &Existing) -> Offer {
    if existing
        .mwaa
        .iter()
        .any(|(env, region)| *env == found.name && *region == found.region)
    {
        return Offer::AlreadyInConfig;
    }
    let version = major_minor(&found.airflow_version);
    if version.is_some_and(|(major, _)| major >= 3) {
        return Offer::Airflow3;
    }
    match found.status.as_str() {
        "AVAILABLE" | "UPDATING" => Offer::Yes {
            older: version.is_some_and(|v| v < (2, 10)),
        },
        other => Offer::Status(other.to_string()),
    }
}

/// One candidate per ARN, sorted by (environment, region, arn), with a unique instance name each.
pub fn candidates(
    found: Vec<Found>,
    profile_order: &[String],
    aws_profile_env: Option<&str>,
    existing: &Existing,
) -> Vec<Candidate> {
    let mut by_arn: BTreeMap<String, (Found, Vec<String>)> = BTreeMap::new();
    for item in found {
        let entry = by_arn
            .entry(item.arn.clone())
            .or_insert_with(|| (item.clone(), Vec::new()));
        if !entry.1.contains(&item.profile) {
            entry.1.push(item.profile);
        }
    }
    let rank = |profile: &String| {
        profile_order
            .iter()
            .position(|p| p == profile)
            .unwrap_or(usize::MAX)
    };
    let mut groups: Vec<(Found, Vec<String>)> = by_arn.into_values().collect();
    for (_, found_by) in &mut groups {
        found_by.sort_by_key(rank);
    }
    groups
        .sort_by(|(a, _), (b, _)| (&a.name, &a.region, &a.arn).cmp(&(&b.name, &b.region, &b.arn)));

    let mut taken: HashSet<String> = existing.names.iter().cloned().collect();
    groups
        .into_iter()
        .map(|(item, found_by)| {
            let offer = offer_for(&item, existing);
            let instance_name = if offer == Offer::AlreadyInConfig {
                item.name.clone()
            } else {
                let profile = found_by.first().map_or("", String::as_str);
                let name = unique_name(&item, profile, &taken);
                taken.insert(name.clone());
                name
            };
            Candidate {
                aws_profile: choose_profile(&found_by, aws_profile_env),
                arn: item.arn,
                environment: item.name,
                region: item.region,
                airflow_version: item.airflow_version,
                instance_name,
                found_by,
                offer,
            }
        })
        .collect()
}

/// The first of `name`, `name-region`, `name-region-profile`, then numbered variants of the last,
/// that is not taken.
fn unique_name(item: &Found, profile: &str, taken: &HashSet<String>) -> String {
    let with_region = format!("{}-{}", item.name, item.region);
    let with_profile = format!("{with_region}-{profile}");
    for name in [&item.name, &with_region, &with_profile] {
        if !taken.contains(name) {
            return name.clone();
        }
    }
    (2..)
        .map(|n| format!("{with_profile}-{n}"))
        .find(|name| !taken.contains(name))
        .expect("an unused suffix exists")
}

/// One `instances:` list item for an MWAA environment, with its `-` at column `dash_indent`.
pub fn entry_yaml(c: &Candidate, dash_indent: usize, newline: &str) -> String {
    let dash = " ".repeat(dash_indent);
    let field = " ".repeat(dash_indent + 2);
    let mut out = format!(
        "{dash}- name: {}{newline}{field}kind: mwaa{newline}{field}environment: {}{newline}{field}region: {}{newline}",
        c.instance_name, c.environment, c.region
    );
    if let Some(profile) = &c.aws_profile {
        out.push_str(&format!("{field}aws_profile: {profile}{newline}"));
    }
    out
}

fn is_comment_or_blank(line: &str) -> bool {
    let line = line.trim();
    line.is_empty() || line.starts_with('#')
}

/// Adds the chosen environments to the config text without touching any other line. `None` when
/// `instances:` holds something other than a block list or `[]`.
pub fn insert_instances(text: &str, chosen: &[&Candidate]) -> Option<String> {
    let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let entries = |indent: usize| -> String {
        chosen
            .iter()
            .map(|c| entry_yaml(c, indent, newline))
            .collect()
    };
    let Some(start) = lines.iter().position(|line| {
        line.trim_end_matches(['\r', '\n'])
            .starts_with("instances:")
    }) else {
        let mut out = text.to_string();
        if !out.is_empty() && !out.ends_with('\n') {
            out.push_str(newline);
        }
        out.push_str(newline);
        out.push_str("instances:");
        out.push_str(newline);
        out.push_str(&entries(2));
        return Some(out);
    };
    let rest = lines[start]
        .trim_end_matches(['\r', '\n'])
        .trim_start_matches("instances:")
        .trim();
    let (value, comment) = match rest.find('#') {
        Some(at) => (rest[..at].trim(), &rest[at..]),
        None => (rest, ""),
    };
    let joined = |before: &[&str], head: &str, after: &[&str], indent: usize| -> String {
        format!(
            "{}{head}{}{after}",
            before.concat(),
            entries(indent),
            after = after.concat()
        )
    };
    match value {
        "[]" => {
            let mut head = String::from("instances:");
            if !comment.is_empty() {
                head.push(' ');
                head.push_str(comment);
            }
            head.push_str(newline);
            Some(joined(&lines[..start], &head, &lines[start + 1..], 2))
        }
        "" => {
            let mut last = start;
            let mut dash_indent = None;
            for (at, line) in lines.iter().enumerate().skip(start + 1) {
                let content = line.trim_end_matches(['\r', '\n']);
                let in_block = content.trim().is_empty()
                    || content.starts_with(char::is_whitespace)
                    || content.starts_with('-');
                if !in_block {
                    break;
                }
                if !is_comment_or_blank(line) {
                    last = at;
                    let trimmed = content.trim_start();
                    if dash_indent.is_none() && (trimmed.starts_with("- ") || trimmed == "-") {
                        dash_indent = Some(content.len() - trimmed.len());
                    }
                }
            }
            let mut head = String::new();
            if !lines[last].ends_with('\n') {
                head.push_str(newline);
            }
            Some(joined(
                &lines[..=last],
                &head,
                &lines[last + 1..],
                dash_indent.unwrap_or(2),
            ))
        }
        _ => None,
    }
}

/// A whole config file for someone who has none yet.
/// Comes last after a write, so the path stays on screen even when the config scrolled past.
pub fn edit_note(path: &std::path::Path) -> String {
    format!(
        "Your config is {}\nIt's a plain text file. Edit it any time to change a setting. config.yaml.example lists every setting.",
        path.display()
    )
}
pub const LOGIN_HINT: &str =
    "To log in from the app with A, add a login under logins: (see config.yaml.example).";
pub const START_HINT: &str = "Start airbud to see them.";
pub const PRESS_ENTER: &str = "Press Enter to start airbud.";

/// Text before the discovered instances in a new config.
const NEW_CONFIG_HEAD: &str = r#"# airbud configuration, written by `airbud discover`.
# Each setting below shows its default, unless its comment says otherwise.

# Login commands, by name. Press `A` to run the login of the instance on screen.
# The command runs with `sh -c`, and only when you press `A`.
# When there is only one login, every MWAA instance uses it.
# logins:
#   work:
#     command: "your-login-command"

# The command `t` runs to tail a running task's log in your terminal, shaped your way.
# Every MWAA instance uses it, unless the instance sets its own `tail_command`.
# The README lists the placeholders.
# tail_command: "aws logs tail airflow-{environment}-Task --log-stream-names {log_path} --follow --since {start} --region {region}"

# Your Airflow instances. The instance list (`I`) and Alt-1 to Alt-9 use this order.
# airbud discover adds new MWAA environments here.
instances:
"#;

/// Comes after the discovered instances. Every line is indented, so a later
/// `insert_instances` still treats it as part of the list and adds new entries above it.
const NEW_CONFIG_INSTANCE_HINTS: &str = r#"
  # To change an instance, put these settings under its name:
  #   # The AWS profile to use. Without it, airbud uses the standard AWS credential chain.
  #   aws_profile: default
  #   # A login name from `logins`. Press `A` to run it.
  #   login: work
  #   # This instance's own `tail_command`, in place of the one above.
  #   tail_command: "aws logs tail airflow-{environment}-Task --log-stream-names {log_path} --follow --since {start} --region {region}"
  #   # Show the instance tab in red (default: false)
  #   production: true
  #   # Where your local copy of the DAG files is.
  #   source:
  #     # The local folder that matches the Airflow dags folder
  #     dags: ~/work/my-airflow-repo/dags
  #     # The dags folder on the Airflow server (MWAA default: /usr/local/airflow/dags)
  #     remote_dags: /usr/local/airflow/dags
  #     # More path prefixes to map. The longest match wins.
  #     paths:
  #       "s3://example-data-lake/pyspark": ~/work/my-spark-repo/pyspark
  #
  # A plain Airflow 2.x instance with basic auth:
  # - name: local
  #   kind: airflow
  #   url: http://localhost:8080
  #   username: admin
  #   # Read the password from an environment variable, or set it with `password:`
  #   password_env: AIRFLOW_PASSWORD
"#;

/// The top-level settings after the instances. `{default_instance}` and `{timezone}` are
/// filled in.
const NEW_CONFIG_SETTINGS: &str = r#"
# The instance to open first (default: the first instance)
# default_instance: {default_instance}

# The time zone for times on screen: "UTC", "local", or an IANA name such as "Europe/London".
# Press `z` to switch between UTC and local time.
{timezone}

# The editor that opens files in the airbud window. Default: $VISUAL, then $EDITOR.
# editor: "nvim"

# The command that opens a page in your browser when you press `W`.
# Linux: "xdg-open", macOS: "open"
# open_command: "open"

# The command that copies text. Without it, airbud copies through your terminal (OSC 52).
# Use a clipboard tool that reads text from stdin.
# Wayland: "wl-copy", X11: "xclip -selection clipboard", macOS: "pbcopy"
# clipboard_command: "pbcopy"

# Use Vim keys (h, j, k, l and more)
# vim_mode: false

# When the splash art shows at start: always, first_of_day or never
# show_splash: first_of_day

# How often the screen on view refreshes, in seconds
# refresh_seconds: 15

# A run is late when it starts this many minutes after its due time
# late_after_minutes: 10

# Tags to hide from the tag row (default: none)
# hide_tags: [production, staging]

# Hide every tag that matches this pattern, for example Jira IDs (default: none)
# hide_tags_matching: '^DENG-\d+$'
"#;

/// A whole config with every setting listed: the chosen instances and `timezone` are on,
/// everything else is a comment showing its default. `timezone` is the machine's IANA zone
/// name, when it could be read.
pub fn new_config_text(chosen: &[&Candidate], timezone: Option<&str>) -> String {
    let mut out = String::from(NEW_CONFIG_HEAD);
    for c in chosen {
        out.push_str(&entry_yaml(c, 2, "\n"));
    }
    out.push_str(NEW_CONFIG_INSTANCE_HINTS);
    let default_instance = chosen
        .first()
        .map_or("production", |c| c.instance_name.as_str());
    let timezone = match timezone {
        Some(tz) => format!("timezone: {tz}"),
        None => "# timezone: UTC".to_string(),
    };
    out.push_str(
        &NEW_CONFIG_SETTINGS
            .replace("{default_instance}", default_instance)
            .replace("{timezone}", &timezone),
    );
    out
}

/// True when `new` is a valid config whose instance names are the names in `old` followed by the
/// chosen ones, in that order.
pub fn check_insertion(old: &str, new: &str, chosen: &[&Candidate]) -> bool {
    let Ok(existing) = existing_from_yaml(old) else {
        return false;
    };
    let Ok(config) = crate::config::Config::from_yaml(new, &|_| Some("x".into())) else {
        return false;
    };
    let expected = existing
        .names
        .iter()
        .cloned()
        .chain(chosen.iter().map(|c| c.instance_name.clone()));
    config.instances.iter().map(|i| i.name.clone()).eq(expected)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanFailure {
    NoCredentials,
    Expired,
    NotAllowed,
    NoRegion,
    Timeout,
    Other(String),
}

/// What one profile and region listed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listing {
    pub found: Vec<Found>,
    /// Environments the list named but that couldn't be read.
    pub skipped: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileReport {
    pub profile: String,
    pub region: Option<String>,
    /// ARNs found.
    pub outcome: Result<Vec<String>, ScanFailure>,
    /// Environments listed but not readable. Always 0 when `outcome` is an error.
    pub skipped: usize,
}

fn failure_text(f: &ScanFailure) -> String {
    match f {
        ScanFailure::NoCredentials => "no AWS credentials. Log in and run discover again.".into(),
        ScanFailure::Expired => "AWS credentials expired. Log in and run discover again.".into(),
        ScanFailure::NotAllowed => {
            "not allowed to list MWAA environments (airflow:ListEnvironments).".into()
        }
        ScanFailure::NoRegion => {
            "no region set. Add one to ~/.aws/config, or pass --region.".into()
        }
        ScanFailure::Timeout => "AWS didn't answer in 10 seconds.".into(),
        ScanFailure::Other(text) => text.clone(),
    }
}

pub fn failure_line(profile: &str, f: &ScanFailure) -> String {
    format!("{profile}: {}", failure_text(f))
}

fn pad(text: &str, width: usize) -> String {
    let fill = width.saturating_sub(text.chars().count());
    format!("{text}{}", " ".repeat(fill))
}

pub fn render_header(profiles: usize) -> String {
    let plural = if profiles == 1 { "profile" } else { "profiles" };
    format!("Looking for MWAA environments in {profiles} {plural}…\n")
}

/// One row per profile and region.
pub fn render_report(reports: &[ProfileReport]) -> String {
    let mut out = String::new();
    let name_width = reports
        .iter()
        .map(|r| r.profile.chars().count())
        .max()
        .unwrap_or(0);
    let region_of = |r: &ProfileReport| r.region.clone().unwrap_or_else(|| "-".into());
    let region_width = reports
        .iter()
        .map(|r| region_of(r).chars().count())
        .max()
        .unwrap_or(0);
    let mut seen: HashSet<&str> = HashSet::new();
    for (i, r) in reports.iter().enumerate() {
        let text = match &r.outcome {
            Err(f) => failure_text(f),
            Ok(arns) => {
                let mut text = format!("{} found", arns.len());
                if !arns.is_empty() && arns.iter().all(|a| seen.contains(a.as_str())) {
                    let same = reports[..i].iter().find(|e| {
                        e.outcome
                            .as_ref()
                            .is_ok_and(|found| arns.iter().all(|a| found.contains(a)))
                    });
                    match same {
                        Some(e) => text.push_str(&format!(" (same as {})", e.profile)),
                        None => text.push_str(" (all found above)"),
                    }
                }
                seen.extend(arns.iter().map(String::as_str));
                if r.skipped > 0 {
                    text.push_str(&format!(
                        ", {} couldn't be read (airflow:GetEnvironment)",
                        r.skipped
                    ));
                }
                text
            }
        };
        let line = format!(
            "  {}   {}   {}",
            pad(&r.profile, name_width),
            pad(&region_of(r), region_width),
            text
        );
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out
}

pub fn render_list(cands: &[Candidate]) -> String {
    let mut number = 0;
    let rows: Vec<[String; 6]> = cands
        .iter()
        .map(|c| {
            let n = match c.offer {
                Offer::Yes { .. } => {
                    number += 1;
                    number.to_string()
                }
                _ => "-".into(),
            };
            let note = match &c.offer {
                Offer::Yes { older: true } => "older than 2.10, may not work".to_string(),
                Offer::Yes { older: false } => String::new(),
                Offer::AlreadyInConfig => "already in config".into(),
                Offer::Airflow3 => "Airflow 3, not supported yet".into(),
                Offer::Status(s) => s.clone(),
            };
            [
                n,
                c.instance_name.clone(),
                c.region.clone(),
                c.airflow_version.clone(),
                c.aws_profile.clone().unwrap_or_else(|| "(default)".into()),
                note,
            ]
        })
        .collect();
    let header = ["#", "Name", "Region", "Airflow", "Profile", ""].map(String::from);
    let mut widths = [0usize; 6];
    for row in std::iter::once(&header).chain(rows.iter()) {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let mut out = String::new();
    for row in std::iter::once(&header).chain(rows.iter()) {
        let cells: Vec<String> = row.iter().zip(widths).map(|(c, w)| pad(c, w)).collect();
        out.push_str(cells.join("  ").trim_end());
        out.push('\n');
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selection {
    All,
    None,
    /// 0-based indexes into the offered candidates, sorted and without repeats.
    These(Vec<usize>),
}

pub fn parse_selection(input: &str, offered: usize) -> Result<Selection, String> {
    let bad = || "Type numbers from the list, like 1,3, or n for none.".to_string();
    let input = input.trim();
    if input.is_empty() || is_yes(input) {
        return Ok(Selection::All);
    }
    if input.eq_ignore_ascii_case("n") {
        return Ok(Selection::None);
    }
    let number = |s: &str| -> Result<usize, String> {
        let n: usize = s.trim().parse().map_err(|_| bad())?;
        if (1..=offered).contains(&n) {
            Ok(n)
        } else {
            Err(bad())
        }
    };
    let mut picked = std::collections::BTreeSet::new();
    for part in input.split(',') {
        match part.split_once('-') {
            Some((a, b)) => {
                let (a, b) = (number(a)?, number(b)?);
                if a > b {
                    return Err(bad());
                }
                picked.extend((a..=b).map(|n| n - 1));
            }
            None => {
                picked.insert(number(part)? - 1);
            }
        }
    }
    Ok(Selection::These(picked.into_iter().collect()))
}

fn is_yes(answer: &str) -> bool {
    answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes")
}

/// The answer to the first-run `[Y/n]` question. `bytes` is what `read_line` returned: 0 means
/// end of input (Ctrl-D), which is no.
pub fn first_run_yes(line: &str, bytes: usize) -> bool {
    let answer = line.trim();
    bytes > 0 && (answer.is_empty() || is_yes(answer))
}

pub fn prompt(offered: usize, path: &std::path::Path) -> String {
    let what = if offered == 1 {
        "1".to_string()
    } else {
        format!("1-{offered}")
    };
    format!(
        "Add {what} to {}?\nEnter for all, a list like 1,3, or n for none: ",
        path.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_edit_note_names_the_file_and_where_every_setting_is_listed() {
        assert_eq!(
            edit_note(std::path::Path::new("/c/config.yaml")),
            "Your config is /c/config.yaml\nIt's a plain text file. Edit it any time to change a setting. config.yaml.example lists every setting."
        );
    }

    fn v(s: &[&str]) -> Vec<String> {
        s.iter().map(|p| p.to_string()).collect()
    }

    fn found(
        arn: &str,
        name: &str,
        region: &str,
        version: &str,
        status: &str,
        profile: &str,
    ) -> Found {
        Found {
            arn: arn.into(),
            name: name.into(),
            region: region.into(),
            airflow_version: version.into(),
            status: status.into(),
            profile: profile.into(),
        }
    }

    fn arn(account: &str, region: &str, name: &str) -> String {
        format!("arn:aws:airflow:{region}:{account}:environment/{name}")
    }

    #[test]
    fn profile_names_keep_file_order_and_merge_files() {
        let config = "[default]\nregion = us-east-1\n[profile prod-admin]\n[sso-session x]\n[profile sandbox]\n";
        let creds = "[default]\naws_access_key_id = a\n[legacy]\n";
        assert_eq!(
            profile_names(config, creds),
            ["default", "prod-admin", "sandbox", "legacy"]
        );
    }

    #[test]
    fn no_profiles_means_default_only() {
        assert_eq!(profile_names("", ""), ["default"]);
    }

    #[test]
    fn credentials_come_from_the_files_unless_they_name_no_profile() {
        use CredentialSource::{DefaultChain, ProfileFiles};
        let config = "[profile sandbox]\nregion = us-east-1\n";
        assert_eq!(credential_source(config, "", "sandbox"), ProfileFiles);
        assert_eq!(credential_source(config, "", "default"), ProfileFiles);
        assert_eq!(credential_source("", "[legacy]\n", "legacy"), ProfileFiles);
        assert_eq!(
            credential_source("", "[default]\n", "default"),
            ProfileFiles
        );
        // No profile in either file: `default` is the fallback, so the plain chain.
        assert_eq!(credential_source("", "", "default"), DefaultChain);
        assert_eq!(
            credential_source("[sso-session x]\n", "", "default"),
            DefaultChain
        );
        // A `--profile` name the files don't have still reads only the files.
        assert_eq!(credential_source("", "", "other"), ProfileFiles);
    }

    #[test]
    fn choose_profile_cases() {
        assert_eq!(choose_profile(&v(&["default", "a"]), None), None);
        assert_eq!(choose_profile(&v(&["default"]), Some("default")), None);
        assert_eq!(
            choose_profile(&v(&["default"]), Some("sandbox")),
            Some("default".into())
        );
        assert_eq!(choose_profile(&v(&["a", "b"]), None), Some("a".into()));
        assert_eq!(
            choose_profile(&v(&["default", "sandbox"]), Some("sandbox")),
            Some("default".into())
        );
        assert_eq!(
            choose_profile(&v(&["sandbox"]), Some("sandbox")),
            Some("sandbox".into())
        );
    }

    #[test]
    fn one_arn_through_two_profiles_appears_once() {
        let a = arn("111111111111", "us-east-1", "etl");
        let list = vec![
            found(&a, "etl", "us-east-1", "2.10.3", "AVAILABLE", "prod-admin"),
            found(&a, "etl", "us-east-1", "2.10.3", "AVAILABLE", "default"),
        ];
        let out = candidates(
            list,
            &v(&["default", "prod-admin"]),
            None,
            &Existing::default(),
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].found_by, ["default", "prod-admin"]);
        assert_eq!(out[0].aws_profile, None);
    }

    #[test]
    fn existing_name_and_region_is_not_offered() {
        let existing = Existing {
            names: v(&["etl"]),
            mwaa: vec![("etl".into(), "us-east-1".into())],
        };
        let list = vec![found(
            &arn("111111111111", "us-east-1", "etl"),
            "etl",
            "us-east-1",
            "2.10.3",
            "AVAILABLE",
            "default",
        )];
        let out = candidates(list, &v(&["default"]), None, &existing);
        assert_eq!(out[0].offer, Offer::AlreadyInConfig);
    }

    #[test]
    fn clashing_names_get_region_then_profile() {
        let existing = Existing {
            names: v(&["etl"]),
            mwaa: vec![],
        };
        let list = vec![
            found(
                &arn("222222222222", "us-west-2", "etl"),
                "etl",
                "us-west-2",
                "2.10.3",
                "AVAILABLE",
                "sandbox",
            ),
            found(
                &arn("111111111111", "us-west-2", "etl"),
                "etl",
                "us-west-2",
                "2.10.3",
                "AVAILABLE",
                "default",
            ),
            found(
                &arn("111111111111", "us-east-1", "etl"),
                "etl",
                "us-east-1",
                "2.10.3",
                "AVAILABLE",
                "default",
            ),
        ];
        let out = candidates(list, &v(&["default", "sandbox"]), None, &existing);
        let names: Vec<_> = out.iter().map(|c| c.instance_name.as_str()).collect();
        assert_eq!(
            names,
            ["etl-us-east-1", "etl-us-west-2", "etl-us-west-2-sandbox"]
        );
        assert_eq!(out[2].aws_profile, Some("sandbox".into()));
    }

    #[test]
    fn status_and_version_decide_the_offer() {
        let offer = |version: &str, status: &str| {
            let list = vec![found(
                &arn("111111111111", "us-east-1", "etl"),
                "etl",
                "us-east-1",
                version,
                status,
                "default",
            )];
            candidates(list, &v(&["default"]), None, &Existing::default())
                .remove(0)
                .offer
        };
        assert_eq!(offer("2.10.3", "AVAILABLE"), Offer::Yes { older: false });
        assert_eq!(offer("2.9.2", "UPDATING"), Offer::Yes { older: true });
        assert_eq!(offer("3.0.6", "AVAILABLE"), Offer::Airflow3);
        assert_eq!(
            offer("2.10.3", "CREATING"),
            Offer::Status("CREATING".into())
        );
    }

    #[test]
    fn existing_reads_names_and_mwaa_entries_without_env() {
        let yaml = "\
instances:
  - name: prod
    kind: mwaa
    environment: prod-env
    region: us-east-1
    extra_field: ignored
  - name: local
    kind: airflow
    url: http://127.0.0.1:8080
    username: admin
    password_env: UNSET_VAR
";
        let existing = existing_from_yaml(yaml).unwrap();
        assert_eq!(existing.names, ["prod", "local"]);
        assert_eq!(
            existing.mwaa,
            [("prod-env".to_string(), "us-east-1".to_string())]
        );
        assert_eq!(existing_from_yaml("").unwrap(), Existing::default());
        assert_eq!(
            existing_from_yaml("# nothing here\n").unwrap(),
            Existing::default()
        );
    }

    fn c(name: &str, region: &str, aws_profile: Option<&str>) -> Candidate {
        Candidate {
            arn: arn("111", region, name),
            environment: name.into(),
            region: region.into(),
            airflow_version: "2.10.3".into(),
            instance_name: name.into(),
            aws_profile: aws_profile.map(str::to_string),
            found_by: vec!["default".into()],
            offer: Offer::Yes { older: false },
        }
    }

    #[test]
    fn entry_has_exactly_the_spec_fields() {
        assert_eq!(
            entry_yaml(&c("production", "us-east-1", None), 2, "\n"),
            "  - name: production\n    kind: mwaa\n    environment: production\n    region: us-east-1\n"
        );
        assert_eq!(
            entry_yaml(&c("production", "us-east-1", Some("sandbox")), 0, "\r\n"),
            "- name: production\r\n  kind: mwaa\r\n  environment: production\r\n  region: us-east-1\r\n  aws_profile: sandbox\r\n"
        );
    }

    #[test]
    fn entry_name_and_environment_come_from_their_own_fields() {
        let mut one = c("prod", "us-east-1", None);
        one.environment = "real-env".into();
        let text = entry_yaml(&one, 2, "\n");
        assert!(text.contains("name: prod\n"));
        assert!(text.contains("environment: real-env\n"));
    }

    #[test]
    fn insert_after_the_last_item_keeps_everything_else() {
        let old = "# top\nlogins:\n  work:\n    command: x\n\ninstances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  # trailing note\n\ntimezone: UTC\n";
        let one = c("prod", "us-east-1", None);
        let new = insert_instances(old, &[&one]).unwrap();
        let at = old.find("    password: p\n").unwrap() + "    password: p\n".len();
        let expected = format!("{}{}{}", &old[..at], entry_yaml(&one, 2, "\n"), &old[at..]);
        assert_eq!(new, expected);
    }

    #[test]
    fn insert_matches_a_four_space_and_a_zero_indent_list() {
        let one = c("prod", "us-east-1", None);
        let four = "instances:\n    - name: a\n      kind: airflow\n";
        let new = insert_instances(four, &[&one]).unwrap();
        assert_eq!(new, format!("{four}{}", entry_yaml(&one, 4, "\n")));
        let zero = "instances:\n- name: a\n  kind: airflow\ntimezone: UTC\n";
        let new = insert_instances(zero, &[&one]).unwrap();
        assert_eq!(
            new,
            format!(
                "instances:\n- name: a\n  kind: airflow\n{}timezone: UTC\n",
                entry_yaml(&one, 0, "\n")
            )
        );
    }

    #[test]
    fn insert_adds_several_entries_in_order() {
        let (a, b) = (c("a", "us-east-1", None), c("b", "eu-west-1", None));
        let new = insert_instances("instances:\n  - name: z\n", &[&a, &b]).unwrap();
        assert_eq!(
            new,
            format!(
                "instances:\n  - name: z\n{}{}",
                entry_yaml(&a, 2, "\n"),
                entry_yaml(&b, 2, "\n")
            )
        );
    }

    #[test]
    fn insert_adds_a_missing_final_newline() {
        let one = c("prod", "us-east-1", None);
        let new = insert_instances("instances:\n  - name: a", &[&one]).unwrap();
        assert_eq!(
            new,
            format!("instances:\n  - name: a\n{}", entry_yaml(&one, 2, "\n"))
        );
    }

    #[test]
    fn insert_into_empty_flow_list() {
        let one = c("prod", "us-east-1", None);
        let new =
            insert_instances("timezone: UTC\ninstances: []\nvim_mode: true\n", &[&one]).unwrap();
        assert_eq!(
            new,
            format!(
                "timezone: UTC\ninstances:\n{}vim_mode: true\n",
                entry_yaml(&one, 2, "\n")
            )
        );
    }

    #[test]
    fn insert_with_no_instances_key_appends_a_block() {
        let one = c("prod", "us-east-1", None);
        let old = "# instances:\n#   - name: x\ntimezone: UTC\n";
        let new = insert_instances(old, &[&one]).unwrap();
        assert_eq!(
            new,
            format!("{old}\ninstances:\n{}", entry_yaml(&one, 2, "\n"))
        );
    }

    #[test]
    fn insert_refuses_other_flow_lists() {
        let one = c("prod", "us-east-1", None);
        assert_eq!(insert_instances("instances: [{name: a}]\n", &[&one]), None);
    }

    #[test]
    fn insert_keeps_crlf() {
        let one = c("prod", "us-east-1", Some("p"));
        let old = "instances:\r\n  - name: a\r\n    kind: airflow\r\n";
        let new = insert_instances(old, &[&one]).unwrap();
        assert!(new.starts_with(old));
        let added = &new[old.len()..];
        assert_eq!(added, entry_yaml(&one, 2, "\r\n"));
        assert_eq!(new.matches('\n').count(), new.matches("\r\n").count());
    }

    #[test]
    fn check_insertion_needs_old_plus_new_and_a_valid_config() {
        let old =
            "instances:\n  - name: a\n    kind: mwaa\n    environment: a\n    region: us-east-1\n";
        let one = c("prod", "us-east-1", None);
        let new = insert_instances(old, &[&one]).unwrap();
        assert!(check_insertion(old, &new, &[&one]));
        // The same name twice.
        let dup = c("a", "us-east-1", None);
        let bad = insert_instances(old, &[&dup]).unwrap();
        assert!(!check_insertion(old, &bad, &[&dup]));
        // Not YAML.
        assert!(!check_insertion(old, "instances: [", &[&one]));
        // Valid, but not old plus the chosen.
        assert!(!check_insertion(old, old, &[&one]));
        // An old file with no instances.
        let none = "timezone: UTC\n";
        let new = insert_instances(none, &[&one]).unwrap();
        assert!(check_insertion(none, &new, &[&one]));
    }

    #[test]
    fn new_config_text_lists_every_setting_from_the_example() {
        let text = new_config_text(&[&c("prod", "us-east-1", None)], Some("Europe/Berlin"));
        let example = include_str!("../../config.yaml.example");
        let keys: Vec<&str> = example
            .lines()
            .filter_map(|l| l.strip_prefix("# ").or(Some(l)))
            .filter(|l| !l.starts_with(' ') && !l.starts_with('-'))
            .filter_map(|l| l.split_once(':').map(|(k, _)| k))
            .filter(|k| !k.is_empty() && k.chars().all(|ch| ch.is_ascii_lowercase() || ch == '_'))
            .collect();
        assert!(keys.contains(&"vim_mode") && keys.contains(&"open_command"));
        for key in keys {
            assert!(
                text.lines().any(|l| {
                    l.starts_with(&format!("{key}:")) || l.starts_with(&format!("# {key}:"))
                }),
                "{key} missing from:\n{text}"
            );
        }
        let commented = |key: &str| {
            text.lines().any(|l| {
                l.trim_start()
                    .strip_prefix('#')
                    .is_some_and(|rest| rest.trim_start().starts_with(&format!("{key}:")))
            })
        };
        for key in [
            "aws_profile",
            "login",
            "tail_command",
            "production",
            "source",
            "dags",
            "remote_dags",
            "paths",
            "password_env",
        ] {
            assert!(commented(key), "{key} missing from:\n{text}");
        }
    }

    #[test]
    fn new_config_text_turns_on_only_the_instances_and_time_zone() {
        let text = new_config_text(&[&c("prod", "us-east-1", None)], Some("Europe/Berlin"));
        let config = crate::config::Config::from_yaml(&text, &|_| None).unwrap();
        let names: Vec<_> = config.instances.iter().map(|i| i.name.as_str()).collect();
        assert_eq!(names, ["prod"]);
        assert!(!config.instances[0].production);
        assert_eq!(config.instances[0].source, None);
        assert_eq!(config.timezone, "Europe/Berlin");
        assert_eq!(config.default_instance, None);
        assert_eq!(config.editor, None);
        assert_eq!(config.open_command, None);
        assert_eq!(config.clipboard_command, None);
        assert!(!config.vim_mode);
        assert_eq!(config.refresh_seconds, 15);
        assert_eq!(config.late_after_minutes, 10);
        assert!(config.hide_tags.is_empty());
        assert_eq!(config.hide_tags_matching, None);
        assert!(config.logins.is_empty());
    }

    #[test]
    fn a_second_discover_adds_to_a_written_config_above_the_hints() {
        let first = c("prod", "us-east-1", None);
        let second = c("dev", "us-east-1", None);
        let old = new_config_text(&[&first], None);
        let new = insert_instances(&old, &[&second]).unwrap();
        assert!(check_insertion(&old, &new, &[&second]));
        let dev = new.find("  - name: dev").unwrap();
        let hints = new.find("  # To change an instance").unwrap();
        assert!(dev < hints, "{new}");
    }

    #[test]
    fn new_config_text_sets_the_detected_time_zone() {
        let text = new_config_text(
            &[&c("prod", "us-east-1", None), &c("dev", "us-east-1", None)],
            Some("America/New_York"),
        );
        let config = crate::config::Config::from_yaml(&text, &|_| None).unwrap();
        assert_eq!(config.timezone, "America/New_York");
        assert_eq!(config.default_instance, None);
        assert!(text.contains("\n# default_instance: prod\n"), "{text}");
    }

    #[test]
    fn new_config_text_without_a_time_zone_comments_it_out() {
        let text = new_config_text(&[&c("prod", "us-east-1", None)], None);
        let config = crate::config::Config::from_yaml(&text, &|_| None).unwrap();
        assert_eq!(config.timezone, "UTC");
        assert!(text.contains("\n# timezone: UTC\n"), "{text}");
    }

    #[test]
    fn new_config_text_parses_and_lists_logins_as_comments() {
        let text = new_config_text(&[&c("prod", "us-east-1", None)], None);
        let config = crate::config::Config::from_yaml(&text, &|_| None).unwrap();
        assert_eq!(config.instances.len(), 1);
        assert!(text.contains("# logins:"));
        assert!(text.contains("#     command: \"your-login-command\""));
    }

    fn report(profile: &str, region: Option<&str>, arns: &[&str]) -> ProfileReport {
        ProfileReport {
            profile: profile.into(),
            region: region.map(str::to_string),
            outcome: Ok(arns.iter().map(|a| a.to_string()).collect()),
            skipped: 0,
        }
    }

    #[test]
    fn failure_lines_match_the_spec() {
        assert_eq!(
            failure_line("sandbox", &ScanFailure::NoCredentials),
            "sandbox: no AWS credentials. Log in and run discover again."
        );
        assert_eq!(
            failure_line("sandbox", &ScanFailure::Expired),
            "sandbox: AWS credentials expired. Log in and run discover again."
        );
        assert_eq!(
            failure_line("sandbox", &ScanFailure::NotAllowed),
            "sandbox: not allowed to list MWAA environments (airflow:ListEnvironments)."
        );
        assert_eq!(
            failure_line("sandbox", &ScanFailure::NoRegion),
            "sandbox: no region set. Add one to ~/.aws/config, or pass --region."
        );
        assert_eq!(
            failure_line("sandbox", &ScanFailure::Timeout),
            "sandbox: AWS didn't answer in 10 seconds."
        );
        assert_eq!(
            failure_line("sandbox", &ScanFailure::Other("boom".into())),
            "sandbox: boom"
        );
    }

    #[test]
    fn report_matches_the_spec_example() {
        let reports = vec![
            report("default", Some("us-east-1"), &["a", "b"]),
            report("prod-admin", Some("us-east-1"), &["a", "b"]),
            ProfileReport {
                profile: "sandbox".into(),
                region: Some("us-west-2".into()),
                outcome: Err(ScanFailure::Expired),
                skipped: 0,
            },
        ];
        assert_eq!(
            render_report(&reports),
            "\x20 default      us-east-1   2 found\n\
             \x20 prod-admin   us-east-1   2 found (same as default)\n\
             \x20 sandbox      us-west-2   AWS credentials expired. Log in and run discover again.\n"
        );
    }

    #[test]
    fn report_handles_one_profile_no_region_zero_found_and_partial_overlap() {
        assert_eq!(
            render_report(&[report("default", None, &[])]),
            "  default   -   0 found\n"
        );
        let reports = vec![
            report("a", Some("r"), &["x"]),
            report("b", Some("r"), &["y"]),
            report("c", Some("r"), &["x", "y"]),
            report("d", Some("r"), &["z"]),
        ];
        let out = render_report(&reports);
        assert!(
            out.contains("  c   r   2 found (all found above)\n"),
            "{out}"
        );
        assert!(out.contains("  b   r   1 found\n"), "{out}");
        assert!(out.contains("  d   r   1 found\n"), "{out}");
    }

    #[test]
    fn header_counts_profiles() {
        assert_eq!(
            render_header(1),
            "Looking for MWAA environments in 1 profile…\n"
        );
        assert_eq!(
            render_header(3),
            "Looking for MWAA environments in 3 profiles…\n"
        );
    }

    #[test]
    fn report_counts_environments_that_could_not_be_read() {
        let mut one = report("a", Some("r"), &["x"]);
        one.skipped = 2;
        let mut same = report("b", Some("r"), &["x"]);
        same.skipped = 1;
        assert_eq!(
            render_report(&[one, same, report("c", Some("r"), &[])]),
            "  a   r   1 found, 2 couldn't be read (airflow:GetEnvironment)\n\
             \x20 b   r   1 found (same as a), 1 couldn't be read (airflow:GetEnvironment)\n\
             \x20 c   r   0 found\n"
        );
    }

    #[test]
    fn list_numbers_only_offered_rows() {
        let a = c("production", "us-east-1", None);
        let mut b = c("legacy", "us-east-1", None);
        b.airflow_version = "2.5.1".into();
        b.offer = Offer::AlreadyInConfig;
        let mut n = c("next-gen", "us-east-1", None);
        n.airflow_version = "3.0.6".into();
        n.offer = Offer::Airflow3;
        let mut s = c("busy", "us-west-2", Some("sandbox"));
        s.offer = Offer::Status("CREATING".into());
        let mut o = c("old", "us-east-1", None);
        o.airflow_version = "2.5.1".into();
        o.offer = Offer::Yes { older: true };
        assert_eq!(
            render_list(&[a, b, n, s, o]),
            "#  Name        Region     Airflow  Profile\n\
             1  production  us-east-1  2.10.3   (default)\n\
             -  legacy      us-east-1  2.5.1    (default)  already in config\n\
             -  next-gen    us-east-1  3.0.6    (default)  Airflow 3, not supported yet\n\
             -  busy        us-west-2  2.10.3   sandbox    CREATING\n\
             2  old         us-east-1  2.5.1    (default)  older than 2.10, may not work\n"
        );
    }

    #[test]
    fn parse_selection_cases() {
        assert_eq!(parse_selection("", 3), Ok(Selection::All));
        assert_eq!(parse_selection("  ", 3), Ok(Selection::All));
        assert_eq!(parse_selection(" n ", 3), Ok(Selection::None));
        assert_eq!(parse_selection("N", 3), Ok(Selection::None));
        for yes in ["y", "Y", " yes ", "YES\n"] {
            assert_eq!(parse_selection(yes, 3), Ok(Selection::All), "{yes}");
        }
        assert_eq!(parse_selection("1,3", 3), Ok(Selection::These(vec![0, 2])));
        assert_eq!(parse_selection("1-2", 3), Ok(Selection::These(vec![0, 1])));
        assert_eq!(
            parse_selection("3, 1-2, 2", 3),
            Ok(Selection::These(vec![0, 1, 2]))
        );
        for bad in ["4", "0", "x", "1,,", "2-1", "1-4", "-1", "1-"] {
            assert_eq!(
                parse_selection(bad, 3),
                Err("Type numbers from the list, like 1,3, or n for none.".into()),
                "{bad}"
            );
        }
    }

    #[test]
    fn first_run_answer() {
        for yes in ["\n", "y\n", "Y\n", " yes \n", "YES\n"] {
            assert!(first_run_yes(yes, yes.len()), "{yes:?}");
        }
        for no in ["n\n", "no\n", "x\n", "nope\n"] {
            assert!(!first_run_yes(no, no.len()), "{no:?}");
        }
        // Ctrl-D: nothing read at all.
        assert!(!first_run_yes("", 0));
    }

    #[test]
    fn prompt_text() {
        let path = std::path::Path::new("/c/config.yaml");
        assert_eq!(
            prompt(2, path),
            "Add 1-2 to /c/config.yaml?\nEnter for all, a list like 1,3, or n for none: "
        );
        assert_eq!(
            prompt(1, path),
            "Add 1 to /c/config.yaml?\nEnter for all, a list like 1,3, or n for none: "
        );
    }
}
