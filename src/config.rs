use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use serde::Deserialize;
use serde::de::{Deserializer, MapAccess, Visitor};

use crate::logic::tail::TailTemplate;

#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub instances: Vec<InstanceConfig>,
    pub default_instance: Option<String>,
    pub timezone: String,
    pub editor: Option<String>,
    pub open_command: Option<String>,
    pub clipboard_command: Option<String>,
    pub vim_mode: bool,
    pub refresh_seconds: u64,
    pub late_after_minutes: i64,
    pub hide_tags: Vec<String>,
    pub hide_tags_matching: Option<String>,
    pub logins: BTreeMap<String, LoginConfig>,
    pub show_splash: ShowSplash,
}

/// When the splash art shows at start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ShowSplash {
    Always,
    /// The first start of each local calendar day.
    #[default]
    FirstOfDay,
    Never,
}

/// A command `A` runs to log in. The app never sees what it produces.
#[derive(Debug, Clone, PartialEq)]
pub struct LoginConfig {
    pub command: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InstanceConfig {
    pub name: String,
    pub kind: InstanceKind,
    pub production: bool,
    pub read_only: bool,
    pub source: Option<SourceConfig>,
    /// A name from `Config::logins`. With exactly one login, MWAA instances
    /// that name none get it.
    pub login: Option<String>,
    /// What `t` runs for a running task, with its placeholders.
    pub tail_command: Option<TailTemplate>,
}

#[derive(Clone, PartialEq)]
pub enum InstanceKind {
    Mwaa {
        environment: String,
        region: String,
        aws_profile: Option<String>,
    },
    Airflow {
        url: String,
        username: String,
        password: String,
    },
}

// Written by hand so `{:?}` never prints the password.
impl fmt::Debug for InstanceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InstanceKind::Mwaa {
                environment,
                region,
                aws_profile,
            } => f
                .debug_struct("Mwaa")
                .field("environment", environment)
                .field("region", region)
                .field("aws_profile", aws_profile)
                .finish(),
            InstanceKind::Airflow { url, username, .. } => f
                .debug_struct("Airflow")
                .field("url", url)
                .field("username", username)
                .field("password", &"***")
                .finish(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SourceConfig {
    pub dags: PathBuf,
    pub remote_dags: Option<String>,
    /// Extra prefix mappings in the order they appear in the file.
    pub paths: Vec<(String, PathBuf)>,
}

#[derive(Debug, Deserialize, Default)]
struct RawConfig {
    instances: Option<Vec<RawInstance>>,
    default_instance: Option<String>,
    timezone: Option<String>,
    editor: Option<String>,
    open_command: Option<String>,
    clipboard_command: Option<String>,
    vim_mode: Option<bool>,
    refresh_seconds: Option<u64>,
    late_after_minutes: Option<i64>,
    hide_tags: Option<Vec<String>>,
    hide_tags_matching: Option<String>,
    logins: Option<BTreeMap<String, RawLogin>>,
    tail_command: Option<String>,
    show_splash: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct RawLogin {
    command: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct RawInstance {
    name: Option<String>,
    kind: Option<String>,
    environment: Option<String>,
    region: Option<String>,
    aws_profile: Option<String>,
    url: Option<String>,
    username: Option<String>,
    password: Option<String>,
    password_env: Option<String>,
    production: Option<bool>,
    read_only: Option<bool>,
    source: Option<RawSource>,
    login: Option<String>,
    tail_command: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct RawSource {
    dags: Option<String>,
    remote_dags: Option<String>,
    paths: Option<OrderedPaths>,
}

/// A YAML mapping read into a list so the file's order survives.
#[derive(Debug, Default)]
struct OrderedPaths(Vec<(String, String)>);

impl<'de> Deserialize<'de> for OrderedPaths {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PathsVisitor;
        impl<'de> Visitor<'de> for PathsVisitor {
            type Value = OrderedPaths;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a mapping of prefixes to folders")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<OrderedPaths, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry::<String, String>()? {
                    entries.push(entry);
                }
                Ok(OrderedPaths(entries))
            }
        }
        deserializer.deserialize_map(PathsVisitor)
    }
}

pub fn default_config_path() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("airbud")
        .join("config.yaml")
}

/// Turns a leading `~` or `~/` into the home directory.
pub fn expand_home(s: &str) -> PathBuf {
    if s == "~" {
        return dirs::home_dir().unwrap_or_else(|| PathBuf::from(s));
    }
    if let Some(rest) = s.strip_prefix("~/")
        && let Some(home) = dirs::home_dir()
    {
        return home.join(rest);
    }
    PathBuf::from(s)
}

pub fn load(path: &Path) -> anyhow::Result<Config> {
    let yaml = std::fs::read_to_string(path).with_context(|| {
        format!(
            "Can't read the config file {}. Copy config.yaml.example there and edit it.",
            path.display()
        )
    })?;
    Config::from_yaml(&yaml, &|name| std::env::var(name).ok())
        .with_context(|| format!("The config file {} has a problem", path.display()))
}

impl Config {
    /// Parses and checks a config file's contents. `env` looks up `password_env` variables.
    pub fn from_yaml(yaml: &str, env: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<Config> {
        let has_content = yaml.lines().map(str::trim).any(|line| {
            !line.is_empty() && !line.starts_with('#') && line != "---" && line != "..."
        });
        // Without this, a quoted number or boolean such as `refresh_seconds: "30"` is an error
        let options = serde_saphyr::options! { coerce_quoted_scalars: true };
        let text = if has_content { yaml } else { "{}" };
        let raw: RawConfig = serde_saphyr::from_str_with_options(text, options)
            .context("The config file isn't valid YAML for airbud")?;

        let mut instances = Vec::new();
        let mut seen = HashSet::new();
        for raw_instance in raw.instances.unwrap_or_default() {
            let instance = validate_instance(raw_instance, env)?;
            if !seen.insert(instance.name.clone()) {
                bail!(
                    "Two instances are named '{}'. Instance names must be different.",
                    instance.name
                );
            }
            instances.push(instance);
        }
        if instances.is_empty() {
            bail!("The config has no instances. Add at least one under 'instances:'.");
        }

        let mut logins = BTreeMap::new();
        for (name, raw_login) in raw.logins.unwrap_or_default() {
            let Some(command) = raw_login.command.filter(|c| !c.trim().is_empty()) else {
                bail!("Login '{name}' has an empty command.");
            };
            logins.insert(name, LoginConfig { command });
        }
        let only_login = (logins.len() == 1)
            .then(|| logins.keys().next().cloned())
            .flatten();
        let shared_tail = raw
            .tail_command
            .as_deref()
            .map(|text| {
                TailTemplate::parse(text, true)
                    .map_err(|reason| anyhow::anyhow!("tail_command {reason}."))
            })
            .transpose()?;
        for instance in &mut instances {
            let mwaa = matches!(instance.kind, InstanceKind::Mwaa { .. });
            if instance.login.is_none() && mwaa {
                instance.login = only_login.clone();
            }
            if instance.tail_command.is_none() && mwaa {
                instance.tail_command = shared_tail.clone();
            }
            if let Some(login) = &instance.login
                && !logins.contains_key(login)
            {
                bail!(
                    "Instance '{}' uses login '{login}', which isn't in logins.",
                    instance.name
                );
            }
        }

        if let Some(default) = &raw.default_instance
            && !seen.contains(default)
        {
            bail!("default_instance '{default}' doesn't match any instance name.");
        }

        if let Some(pattern) = &raw.hide_tags_matching
            && let Err(err) = regex::Regex::new(pattern)
        {
            bail!("hide_tags_matching '{pattern}' isn't a valid pattern: {err}");
        }

        if raw.refresh_seconds == Some(0) {
            bail!("refresh_seconds must be at least 1.");
        }
        if raw.late_after_minutes.is_some_and(|m| m < 0) {
            bail!("late_after_minutes can't be negative.");
        }

        let show_splash = match raw.show_splash.as_deref() {
            None | Some("first_of_day") => ShowSplash::FirstOfDay,
            Some("always") => ShowSplash::Always,
            Some("never") => ShowSplash::Never,
            Some(_) => bail!("show_splash must be always, first_of_day or never."),
        };

        let timezone = raw.timezone.unwrap_or_else(|| "UTC".to_string());
        if timezone != "local" && timezone.parse::<crate::logic::zone::Tz>().is_err() {
            bail!(
                "timezone '{timezone}' isn't known. Use UTC, local, or a name like Europe/Berlin."
            );
        }

        Ok(Config {
            instances,
            default_instance: raw.default_instance,
            timezone,
            editor: raw.editor,
            open_command: raw.open_command,
            clipboard_command: raw.clipboard_command,
            vim_mode: raw.vim_mode.unwrap_or(false),
            refresh_seconds: raw.refresh_seconds.unwrap_or(15),
            late_after_minutes: raw.late_after_minutes.unwrap_or(10),
            hide_tags: raw.hide_tags.unwrap_or_default(),
            hide_tags_matching: raw.hide_tags_matching,
            logins,
            show_splash,
        })
    }
}

fn validate_instance(
    raw: RawInstance,
    env: &dyn Fn(&str) -> Option<String>,
) -> anyhow::Result<InstanceConfig> {
    let name = raw
        .name
        .filter(|n| !n.trim().is_empty())
        .context("An instance is missing its 'name'.")?;
    let required = |value: Option<String>, field: &str| -> anyhow::Result<String> {
        value
            .filter(|v| !v.trim().is_empty())
            .with_context(|| format!("instance '{name}' needs '{field}'."))
    };

    let kind = match raw.kind.as_deref() {
        Some("mwaa") => InstanceKind::Mwaa {
            environment: required(raw.environment, "environment")?,
            region: required(raw.region, "region")?,
            aws_profile: raw.aws_profile,
        },
        Some("airflow") => {
            let url = required(raw.url, "url")?;
            let username = required(raw.username, "username")?;
            let inline = raw.password.filter(|p| !p.is_empty());
            let password = match (inline, raw.password_env) {
                (Some(password), _) => password,
                (None, Some(var)) => env(&var).filter(|v| !v.is_empty()).with_context(|| {
                    format!(
                        "instance '{name}' reads its password from the environment variable {var}, but it isn't set."
                    )
                })?,
                (None, None) => bail!("instance '{name}' needs password or password_env."),
            };
            InstanceKind::Airflow {
                url,
                username,
                password,
            }
        }
        Some(other) => {
            bail!("instance '{name}' has kind '{other}'. Use 'mwaa' or 'airflow'.")
        }
        None => bail!("instance '{name}' needs 'kind' (mwaa or airflow)."),
    };

    let source = raw
        .source
        .map(|source| -> anyhow::Result<SourceConfig> {
            let dags = source
                .dags
                .with_context(|| format!("instance '{name}' has a source without 'dags'."))?;
            Ok(SourceConfig {
                dags: expand_home(&dags),
                remote_dags: source.remote_dags,
                paths: source
                    .paths
                    .map(|p| p.0)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|(prefix, dir)| (prefix, expand_home(&dir)))
                    .collect(),
            })
        })
        .transpose()?;

    let mwaa = matches!(kind, InstanceKind::Mwaa { .. });
    let tail_command = raw
        .tail_command
        .map(|text| {
            TailTemplate::parse(&text, mwaa)
                .map_err(|reason| anyhow::anyhow!("instance '{name}' tail_command {reason}."))
        })
        .transpose()?;

    Ok(InstanceConfig {
        name,
        kind,
        production: raw.production.unwrap_or(false),
        read_only: raw.read_only.unwrap_or(false),
        source,
        login: raw.login,
        tail_command,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn the_default_config_lives_in_an_airbud_folder() {
        assert!(
            default_config_path().ends_with("airbud/config.yaml"),
            "{:?}",
            default_config_path()
        );
    }

    fn err_text(yaml: &str, env: &dyn Fn(&str) -> Option<String>) -> String {
        format!("{:#}", Config::from_yaml(yaml, env).unwrap_err())
    }

    const SPEC_EXAMPLE: &str = r#"
logins:                          # optional; `A` runs one, only when you press it
  work:
    command: "saml2aws login"    # run with `sh -c`

instances:                       # a list, so the order of the instance bar is yours
  - name: production
    kind: mwaa
    environment: production-example-airflow
    region: us-east-1
    aws_profile: default         # optional; otherwise the standard AWS credential chain
    login: work                  # optional with one login, which MWAA instances get anyway
    production: true             # red instance tab and red dialogs; every change needs y
    source:
      dags: ~/code/airflow-dags/dags   # local folder matching Airflow's dags folder
      # remote_dags: /usr/local/airflow/dags # default for MWAA
      paths:                     # extra prefix mappings, longest match wins (used after v1 for Spark)
        "s3://example-data-lake/pyspark": ~/code/spark-jobs/pyspark

  - name: staging
    kind: mwaa
    environment: staging-example-airflow
    region: us-east-1
    source:
      dags: ~/code/airflow-dags/dags

  - name: demo
    kind: airflow                # plain Airflow 2.x with basic auth
    url: http://localhost:18080
    username: admin
    password_env: AIRBUD_DEMO_PASSWORD   # or `password:` inline
    read_only: true              # airbud can't change anything on this instance

default_instance: production
timezone: UTC                    # UTC | local | an IANA name; `z` toggles UTC/local
editor: nvim                     # else $VISUAL, then $EDITOR
open_command: open               # for `W`
vim_mode: false
refresh_seconds: 15
late_after_minutes: 10
hide_tags: [production, staging]
hide_tags_matching: '^DEMO-\d+$' # hide Jira-id tags from the tag row
"#;

    const ONE_AIRFLOW: &str = "instances:\n  - name: a\n    kind: airflow\n    url: http://x\n    username: u\n    password: p\n";

    #[test]
    fn tail_command_is_read_per_instance() {
        let tail = "ssh {hostname} tail -f /logs/{log_path}";
        let yaml = format!(
            "instances:\n  - name: a\n    kind: airflow\n    url: http://x\n    username: u\n    password: p\n    tail_command: \"{tail}\"\n  - name: b\n    kind: airflow\n    url: http://y\n    username: u\n    password: p\n"
        );
        let config = Config::from_yaml(&yaml, &no_env).unwrap();
        assert_eq!(
            config.instances[0].tail_command,
            Some(TailTemplate::parse(tail, false).unwrap())
        );
        assert_eq!(config.instances[1].tail_command, None);
    }

    #[test]
    fn a_bad_tail_command_names_the_instance() {
        let yaml = format!("{ONE_AIRFLOW}    tail_command: \"tail {{regoin}}\"\n");
        assert_eq!(
            err_text(&yaml, &no_env),
            "instance 'a' tail_command has an unknown placeholder {regoin}."
        );
    }

    #[test]
    fn a_root_tail_command_is_the_default_for_mwaa_instances() {
        let shared = "aws logs tail airflow-{environment}-Task --log-stream-names {log_path}";
        let own = "aws logs tail {log_path} --region {region}";
        let mwaa = |name: &str, extra: &str| {
            format!("  - name: {name}\n    kind: mwaa\n    environment: e\n    region: r\n{extra}")
        };
        let yaml = format!(
            "tail_command: \"{shared}\"\ninstances:\n{}{}  - name: plain\n    kind: airflow\n    url: http://x\n    username: u\n    password: p\n",
            mwaa("shared", ""),
            mwaa("own", &format!("    tail_command: \"{own}\"\n")),
        );
        let config = Config::from_yaml(&yaml, &no_env).unwrap();
        let tail = |i: usize| config.instances[i].tail_command.clone();
        assert_eq!(tail(0), Some(TailTemplate::parse(shared, true).unwrap()));
        assert_eq!(tail(1), Some(TailTemplate::parse(own, true).unwrap()));
        assert_eq!(tail(2), None);
    }

    #[test]
    fn a_bad_root_tail_command_is_an_error() {
        let yaml = format!("tail_command: \"tail {{regoin}}\"\n{ONE_AIRFLOW}");
        assert_eq!(
            err_text(&yaml, &no_env),
            "tail_command has an unknown placeholder {regoin}."
        );
    }

    fn with_login(logins: &str, login: &str) -> String {
        format!(
            "{logins}instances:\n  - name: production\n    kind: airflow\n    url: http://x\n    username: u\n    password: p\n{login}"
        )
    }

    #[test]
    fn logins_are_read() {
        let yaml = with_login(
            "logins:\n  work:\n    command: \"saml2aws login\"\n",
            "    login: work\n",
        );
        let config = Config::from_yaml(&yaml, &no_env).unwrap();
        assert_eq!(config.logins["work"].command, "saml2aws login");
        assert_eq!(config.instances[0].login.as_deref(), Some("work"));
    }

    #[test]
    fn logins_are_optional() {
        let config = Config::from_yaml(ONE_AIRFLOW, &no_env).unwrap();
        assert!(config.logins.is_empty());
        assert_eq!(config.instances[0].login, None);
    }

    #[test]
    fn unused_login_is_fine() {
        let yaml = with_login("logins:\n  spare:\n    command: \"true\"\n", "");
        assert!(Config::from_yaml(&yaml, &no_env).is_ok());
    }

    fn mwaa_and_airflow(logins: &str, login: &str) -> String {
        format!(
            "{logins}instances:\n  - name: prod\n    kind: mwaa\n    environment: e\n    region: us-east-1\n{login}  - name: local\n    kind: airflow\n    url: http://x\n    username: u\n    password: p\n"
        )
    }

    #[test]
    fn a_single_login_is_the_default_for_mwaa_instances() {
        let yaml = mwaa_and_airflow("logins:\n  work:\n    command: \"true\"\n", "");
        let config = Config::from_yaml(&yaml, &no_env).unwrap();
        assert_eq!(config.instances[0].login.as_deref(), Some("work"));
        assert_eq!(config.instances[1].login, None);
    }

    #[test]
    fn several_logins_have_no_default() {
        let yaml = mwaa_and_airflow(
            "logins:\n  work:\n    command: \"true\"\n  home:\n    command: \"true\"\n",
            "",
        );
        let config = Config::from_yaml(&yaml, &no_env).unwrap();
        assert_eq!(config.instances[0].login, None);
    }

    #[test]
    fn a_named_login_wins_over_the_default() {
        let yaml = mwaa_and_airflow(
            "logins:\n  work:\n    command: \"true\"\n",
            "    login: work\n",
        );
        let config = Config::from_yaml(&yaml, &no_env).unwrap();
        assert_eq!(config.instances[0].login.as_deref(), Some("work"));
    }

    #[test]
    fn unknown_login_is_an_error() {
        let yaml = with_login(
            "logins:\n  work:\n    command: \"true\"\n",
            "    login: wrok\n",
        );
        let text = err_text(&yaml, &no_env);
        assert!(
            text.contains("Instance 'production' uses login 'wrok', which isn't in logins."),
            "{text}"
        );
    }

    #[test]
    fn a_config_without_instances_says_where_to_add_one() {
        assert_eq!(
            err_text("instances: []\n", &no_env),
            "The config has no instances. Add at least one under 'instances:'."
        );
    }

    #[test]
    fn empty_login_command_is_an_error() {
        for logins in [
            "logins:\n  work:\n    command: \"  \"\n",
            "logins:\n  work: {}\n",
        ] {
            let text = err_text(&with_login(logins, ""), &no_env);
            assert!(
                text.contains("Login 'work' has an empty command."),
                "{text}"
            );
        }
    }

    #[test]
    fn unknown_timezone_is_a_config_error() {
        let yaml = format!("timezone: Mars/Olympus\n{ONE_AIRFLOW}");
        let text = err_text(&yaml, &|_| None);
        assert!(text.contains("Mars/Olympus"), "{text}");
        for ok in ["UTC", "local", "Europe/Berlin"] {
            let yaml = format!("timezone: {ok}\n{ONE_AIRFLOW}");
            assert!(Config::from_yaml(&yaml, &|_| None).is_ok(), "{ok}");
        }
    }

    #[test]
    fn parses_spec_example() {
        let env = |name: &str| (name == "AIRBUD_DEMO_PASSWORD").then(|| "secret".to_string());
        let config = Config::from_yaml(SPEC_EXAMPLE, &env).unwrap();

        let names: Vec<_> = config.instances.iter().map(|i| i.name.as_str()).collect();
        assert_eq!(names, ["production", "staging", "demo"]);

        let production = &config.instances[0];
        assert_eq!(
            production.kind,
            InstanceKind::Mwaa {
                environment: "production-example-airflow".into(),
                region: "us-east-1".into(),
                aws_profile: Some("default".into()),
            }
        );
        assert!(production.production);
        assert_eq!(production.login.as_deref(), Some("work"));
        assert_eq!(config.logins["work"].command, "saml2aws login");
        assert!(!config.instances[1].production);
        assert_eq!(config.instances[1].login.as_deref(), Some("work"));
        assert_eq!(config.instances[2].login, None);

        assert_eq!(
            config.instances[2].kind,
            InstanceKind::Airflow {
                url: "http://localhost:18080".into(),
                username: "admin".into(),
                password: "secret".into(),
            }
        );
        assert_eq!(config.default_instance.as_deref(), Some("production"));
        assert_eq!(config.editor.as_deref(), Some("nvim"));
        assert_eq!(config.open_command.as_deref(), Some("open"));
        assert_eq!(config.hide_tags, ["production", "staging"]);
        assert_eq!(config.hide_tags_matching.as_deref(), Some(r"^DEMO-\d+$"));
    }

    #[test]
    fn applies_defaults() {
        let config = Config::from_yaml(ONE_AIRFLOW, &no_env).unwrap();
        assert_eq!(config.timezone, "UTC");
        assert_eq!(config.refresh_seconds, 15);
        assert_eq!(config.late_after_minutes, 10);
        assert!(!config.vim_mode);
        assert!(!config.instances[0].production);
        assert!(!config.instances[0].read_only);
        assert!(config.instances[0].source.is_none());
    }

    #[test]
    fn source_paths_keep_file_order() {
        let yaml = "instances:
  - name: a
    kind: airflow
    url: http://x
    username: u
    password: p
    source:
      dags: /d
      paths:
        \"s3://z\": /z
        \"s3://a\": /a
        \"s3://m\": /m
";
        let config = Config::from_yaml(yaml, &no_env).unwrap();
        let source = config.instances[0].source.as_ref().unwrap();
        let prefixes: Vec<_> = source.paths.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(prefixes, ["s3://z", "s3://a", "s3://m"]);
    }

    #[test]
    fn expands_home_in_source_dirs() {
        let yaml = "instances:
  - name: a
    kind: airflow
    url: http://x
    username: u
    password: p
    source:
      dags: ~/x/dags
";
        let config = Config::from_yaml(yaml, &no_env).unwrap();
        let source = config.instances[0].source.as_ref().unwrap();
        assert_eq!(source.dags, dirs::home_dir().unwrap().join("x/dags"));
    }

    #[test]
    fn mwaa_without_environment_names_instance_and_field() {
        let yaml = "instances:\n  - name: prod\n    kind: mwaa\n    region: us-east-1\n";
        let err = err_text(yaml, &no_env);
        assert!(err.contains("instance 'prod'"), "{err}");
        assert!(err.contains("environment"), "{err}");
    }

    #[test]
    fn airflow_without_password_or_env_is_an_error() {
        let yaml =
            "instances:\n  - name: a\n    kind: airflow\n    url: http://x\n    username: u\n";
        let err = err_text(yaml, &no_env);
        assert!(err.contains("password or password_env"), "{err}");
    }

    #[test]
    fn missing_password_env_var_is_an_error() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://x\n    username: u\n    password_env: NOPE_PASSWORD\n";
        let err = err_text(yaml, &no_env);
        assert!(err.contains("NOPE_PASSWORD"), "{err}");
    }

    #[test]
    fn duplicate_instance_names_are_an_error() {
        let yaml = format!(
            "{ONE_AIRFLOW}  - name: a\n    kind: airflow\n    url: http://y\n    username: u\n    password: p\n"
        );
        let err = err_text(&yaml, &no_env);
        assert!(err.contains("'a'"), "{err}");
    }

    #[test]
    fn default_instance_must_exist() {
        let yaml = format!("{ONE_AIRFLOW}default_instance: nope\n");
        let err = err_text(&yaml, &no_env);
        assert!(err.contains("default_instance 'nope'"), "{err}");
    }

    #[test]
    fn bad_hide_tags_matching_regex_is_an_error() {
        let yaml = format!("{ONE_AIRFLOW}hide_tags_matching: '('\n");
        let err = err_text(&yaml, &no_env);
        assert!(err.contains("hide_tags_matching"), "{err}");
    }

    #[test]
    fn debug_output_redacts_password() {
        let config = Config::from_yaml(ONE_AIRFLOW, &no_env).unwrap();
        let text = format!("{config:?}");
        assert!(!text.contains("\"p\""), "{text}");
        assert!(text.contains("***"), "{text}");
    }

    #[test]
    fn a_time_zone_in_the_wrong_case_is_an_error() {
        let err = err_text(&format!("{ONE_AIRFLOW}timezone: europe/berlin\n"), &no_env);
        assert!(err.contains("europe/berlin"), "{err}");
    }

    #[test]
    fn zero_refresh_seconds_is_an_error() {
        let yaml = format!("{ONE_AIRFLOW}refresh_seconds: 0\n");
        let err = err_text(&yaml, &no_env);
        assert!(err.contains("refresh_seconds must be at least 1"), "{err}");
    }

    #[test]
    fn numbers_and_booleans_can_have_quotes() {
        let yaml = r#"
vim_mode: "true"
refresh_seconds: "30"
late_after_minutes: '5'
instances:
  - name: "1"
    kind: airflow
    url: http://localhost:8080
    username: admin
    password: "1234"
    production: "true"
    read_only: 'true'
"#;
        let config = Config::from_yaml(yaml, &no_env).unwrap();
        assert!(config.vim_mode);
        assert_eq!(config.refresh_seconds, 30);
        assert_eq!(config.late_after_minutes, 5);
        assert_eq!(config.instances[0].name, "1");
        assert!(config.instances[0].production);
        assert!(config.instances[0].read_only);
    }

    #[test]
    fn show_splash_defaults_to_first_of_day() {
        let config = Config::from_yaml(ONE_AIRFLOW, &no_env).unwrap();
        assert_eq!(config.show_splash, ShowSplash::FirstOfDay);
    }

    #[test]
    fn show_splash_reads_each_value() {
        for (text, mode) in [
            ("always", ShowSplash::Always),
            ("first_of_day", ShowSplash::FirstOfDay),
            ("never", ShowSplash::Never),
        ] {
            let yaml = format!("{ONE_AIRFLOW}show_splash: {text}\n");
            assert_eq!(Config::from_yaml(&yaml, &no_env).unwrap().show_splash, mode);
        }
    }

    #[test]
    fn show_splash_rejects_other_values() {
        let yaml = format!("{ONE_AIRFLOW}show_splash: sometimes\n");
        let err = err_text(&yaml, &no_env);
        assert!(
            err.contains("show_splash must be always, first_of_day or never."),
            "{err}"
        );
    }

    #[test]
    fn negative_late_after_minutes_is_an_error() {
        let yaml = format!("{ONE_AIRFLOW}late_after_minutes: -1\n");
        let err = err_text(&yaml, &no_env);
        assert!(
            err.contains("late_after_minutes can't be negative"),
            "{err}"
        );
    }

    #[test]
    fn empty_inline_password_counts_as_missing() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://x\n    username: u\n    password: \"\"\n";
        let err = err_text(yaml, &no_env);
        assert!(err.contains("password or password_env"), "{err}");
    }

    #[test]
    fn shipped_example_parses() {
        let env = |name: &str| (name == "AIRBUD_DEMO_PASSWORD").then(|| "x".to_string());
        let config = Config::from_yaml(include_str!("../config.yaml.example"), &env).unwrap();
        assert_eq!(config.instances.len(), 3);
    }
}
