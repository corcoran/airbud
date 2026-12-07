pub mod allow;
pub mod auth;
pub mod client;
pub mod discover;
#[cfg(any(test, feature = "test-support"))]
pub mod fake;
pub mod mwaa;
pub mod types;
pub mod v1;
pub mod v1_writer;

use std::sync::Arc;
use std::time::Instant;

use anyhow::Context;

use crate::config::{InstanceConfig, InstanceKind};
use crate::logic::startup::{self, Call, CheckReport};

/// The read client, and the writer unless the instance is `read_only`.
pub struct Clients {
    pub read: Arc<dyn client::AirflowClient>,
    pub write: Option<Arc<dyn client::AirflowWriter>>,
}

/// Builds the clients for one configured instance. Makes no network call.
pub fn build_clients(cfg: &InstanceConfig) -> anyhow::Result<Clients> {
    let v1 = build_v1(cfg)?;
    let write: Option<Arc<dyn client::AirflowWriter>> = if cfg.read_only {
        None
    } else {
        Some(Arc::new(v1_writer::V1Writer::sharing(&v1)))
    };
    Ok(Clients {
        read: Arc::new(v1),
        write,
    })
}

/// Builds the read client for one configured instance. Makes no network call.
pub fn build_client(cfg: &InstanceConfig) -> anyhow::Result<Arc<dyn client::AirflowClient>> {
    Ok(Arc::new(build_v1(cfg)?))
}

fn build_v1(cfg: &InstanceConfig) -> anyhow::Result<v1::V1Client> {
    match &cfg.kind {
        InstanceKind::Airflow {
            url,
            username,
            password,
        } => {
            let base = url::Url::parse(url).with_context(|| format!("bad Airflow url: {url}"))?;
            let auth = auth::Auth::Basic {
                username: username.clone(),
                password: password.clone(),
            };
            Ok(v1::V1Client::new(base, auth))
        }
        InstanceKind::Mwaa {
            environment,
            region,
            aws_profile,
        } => {
            let session = mwaa_session(environment, region, aws_profile)?;
            let base = url::Url::parse("https://mwaa.invalid")?;
            Ok(v1::V1Client::new(base, auth::Auth::Mwaa(session)))
        }
    }
}

/// Builds an MWAA session. Makes no network call.
pub fn mwaa_session(
    environment: &str,
    region: &str,
    aws_profile: &Option<String>,
) -> anyhow::Result<Arc<mwaa::MwaaSession>> {
    let source = Arc::new(mwaa::AwsWebTokenSource::new(
        environment.to_string(),
        region.to_string(),
        aws_profile.clone(),
    ));
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .context("could not build the login HTTP client")?;
    Ok(Arc::new(mwaa::MwaaSession::new(
        source,
        http,
        Arc::new(Instant::now),
    )))
}

/// Checks one instance in order and reports the first step that fails.
/// MWAA: `version()` (which logs in), then `list_dags()`. Plain Airflow:
/// `health()`, `version()`, `list_dags()`.
pub async fn check_instance(
    cfg: &InstanceConfig,
    client: &dyn client::AirflowClient,
) -> CheckReport {
    let (mwaa, host, env, region) = match &cfg.kind {
        InstanceKind::Mwaa {
            environment,
            region,
            ..
        } => (
            true,
            environment.clone(),
            environment.clone(),
            region.clone(),
        ),
        InstanceKind::Airflow { url, .. } => (false, plain_host(url), String::new(), String::new()),
    };
    let fail = |call: Call, err: client::ClientError| {
        let (step, e) = startup::classify(mwaa, call, &err);
        crate::debug_log(&format!("access check failed at {call:?}: {}", brief(&err)));
        CheckReport {
            ok: false,
            failed_step: Some(step),
            message: startup::failure_message(step, &e, &host, &env, &region, cfg.login.is_some()),
            version: None,
            version_warning: None,
            dag_count: None,
            first_dag: None,
            why: crate::logic::errors::reason(&err),
            transient: crate::logic::errors::transient(&err),
        }
    };

    if !mwaa && let Err(e) = client.health().await {
        return fail(Call::Health, e);
    }
    let version = match client.version().await {
        Ok(v) => v.version,
        Err(e) => return fail(Call::Version, e),
    };
    let dags = match client.list_dags().await {
        Ok(d) => d,
        Err(e) => return fail(Call::ListDags, e),
    };
    CheckReport {
        ok: true,
        failed_step: None,
        message: "Connected".into(),
        version_warning: startup::version_warning(&version),
        version: Some(version),
        dag_count: Some(dags.len()),
        first_dag: dags.first().map(|d| d.dag_id.clone()),
        why: String::new(),
        transient: false,
    }
}

/// Error text for the debug log: bodies are cut short and only the variant's
/// own text is kept, so no cookie or token can appear.
fn brief(err: &client::ClientError) -> String {
    let text = match err {
        client::ClientError::Http { status, body } => format!("HTTP {status}: {body}"),
        other => format!("{other:?}"),
    };
    text.chars().take(300).collect()
}

pub fn plain_host(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(u) => match (u.host_str(), u.port()) {
            (Some(h), Some(p)) => format!("{h}:{p}"),
            (Some(h), None) => h.to_string(),
            _ => url.to_string(),
        },
        Err(_) => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(kind: InstanceKind) -> InstanceConfig {
        InstanceConfig {
            name: "x".into(),
            kind,
            production: false,
            read_only: true,
            source: None,
            login: None,
            tail_command: None,
        }
    }

    #[test]
    fn builds_both_kinds_and_rejects_a_bad_url() {
        assert!(
            build_client(&cfg(InstanceKind::Airflow {
                url: "http://localhost:8080".into(),
                username: "a".into(),
                password: "b".into(),
            }))
            .is_ok()
        );
        assert!(
            build_client(&cfg(InstanceKind::Airflow {
                url: "not a url".into(),
                username: "a".into(),
                password: "b".into(),
            }))
            .is_err()
        );
        assert!(
            build_client(&cfg(InstanceKind::Mwaa {
                environment: "e".into(),
                region: "eu-west-1".into(),
                aws_profile: None,
            }))
            .is_ok()
        );
    }

    fn plain_kind() -> InstanceKind {
        InstanceKind::Airflow {
            url: "http://localhost:8080".into(),
            username: "a".into(),
            password: "b".into(),
        }
    }

    #[test]
    fn read_only_instances_get_no_writer() {
        let c = cfg(plain_kind());
        assert!(c.read_only);
        assert!(build_clients(&c).unwrap().write.is_none());
    }

    #[test]
    fn other_instances_get_a_writer() {
        let mut c = cfg(plain_kind());
        c.read_only = false;
        assert!(build_clients(&c).unwrap().write.is_some());
    }

    fn mwaa_cfg() -> InstanceConfig {
        cfg(InstanceKind::Mwaa {
            environment: "env1".into(),
            region: "eu-west-1".into(),
            aws_profile: Some("p".into()),
        })
    }

    fn plain_cfg() -> InstanceConfig {
        cfg(InstanceKind::Airflow {
            url: "http://127.0.0.1:18999".into(),
            username: "a".into(),
            password: "b".into(),
        })
    }

    #[tokio::test]
    async fn check_reports_first_failing_step() {
        use crate::logic::startup::CheckStep;
        let fake = fake::FakeClient::new();
        fake.set_version(Err(client::ClientError::Login(
            client::LoginError::CredentialsExpired,
        )));
        let r = check_instance(&mwaa_cfg(), &fake).await;
        assert!(!r.ok);
        assert_eq!(r.failed_step, Some(CheckStep::Credentials));
        assert!(r.message.starts_with("AWS credentials expired"));
        assert_eq!(fake.calls().len(), 1);

        let fake = fake::FakeClient::new();
        fake.set_health(Err(client::ClientError::Network("refused".into())));
        let r = check_instance(&plain_cfg(), &fake).await;
        assert_eq!(r.failed_step, Some(CheckStep::Webserver));
        assert_eq!(r.message, "127.0.0.1:18999 not answering");
        assert_eq!(fake.calls().len(), 1);

        let fake = fake::FakeClient::new();
        fake.set_health(Ok(types::Health {
            scheduler_status: None,
        }));
        fake.set_version(Err(client::ClientError::Unauthorized));
        let r = check_instance(&plain_cfg(), &fake).await;
        assert_eq!(r.failed_step, Some(CheckStep::Api));
        assert_eq!(r.message, "Username or password rejected");

        let fake = fake::FakeClient::new();
        fake.set_version(Ok(types::Version {
            version: "2.10.1".into(),
        }));
        fake.set_list_dags(Err(client::ClientError::Forbidden));
        let r = check_instance(&mwaa_cfg(), &fake).await;
        assert_eq!(r.failed_step, Some(CheckStep::Api));
        assert_eq!(r.message, "Logged in, but Airflow refused API access");
    }

    #[tokio::test]
    async fn the_check_reports_the_first_dag() {
        let dag = |id: &str| -> types::Dag {
            serde_json::from_value(serde_json::json!({
                "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            }))
            .unwrap()
        };
        let fake = fake::FakeClient::new();
        fake.set_health(Ok(types::Health {
            scheduler_status: Some("healthy".into()),
        }));
        fake.set_version(Ok(types::Version {
            version: "2.10.5".into(),
        }));
        fake.set_list_dags(Ok(vec![dag("a"), dag("b")]));
        let r = check_instance(&plain_cfg(), &fake).await;
        assert_eq!(r.first_dag.as_deref(), Some("a"));

        fake.set_list_dags(Ok(vec![]));
        let r = check_instance(&plain_cfg(), &fake).await;
        assert!(r.ok);
        assert_eq!(r.first_dag, None);
    }

    #[tokio::test]
    async fn check_ok_reads_version_and_dag_count() {
        let fake = fake::FakeClient::new();
        fake.set_health(Ok(types::Health {
            scheduler_status: Some("healthy".into()),
        }));
        fake.set_version(Ok(types::Version {
            version: "2.9.3".into(),
        }));
        fake.set_list_dags(Ok(vec![]));
        let r = check_instance(&plain_cfg(), &fake).await;
        assert!(r.ok, "{}", r.message);
        assert_eq!(r.failed_step, None);
        assert_eq!(r.version.as_deref(), Some("2.9.3"));
        assert!(r.version_warning.is_some());
        assert_eq!(r.dag_count, Some(0));
    }

    #[tokio::test]
    async fn check_shows_fixed_sentences_for_odd_answers() {
        use crate::logic::startup::CheckStep;
        let fake = fake::FakeClient::new();
        fake.set_health(Ok(types::Health {
            scheduler_status: None,
        }));
        fake.set_version(Err(client::ClientError::Decode(
            "<html>secret</html>".into(),
        )));
        let r = check_instance(&plain_cfg(), &fake).await;
        assert_eq!(r.failed_step, Some(CheckStep::Api));
        assert_eq!(
            r.message,
            "127.0.0.1:18999 answered, but not like Airflow's API (wrong URL?)"
        );

        let fake = fake::FakeClient::new();
        fake.set_version(Ok(types::Version {
            version: "2.10.0".into(),
        }));
        fake.set_list_dags(Err(client::ClientError::Login(
            client::LoginError::CredentialsExpired,
        )));
        let r = check_instance(&mwaa_cfg(), &fake).await;
        assert_eq!(r.failed_step, Some(CheckStep::Credentials));
    }
}
