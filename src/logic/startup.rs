use crate::airflow::client::{ClientError, LoginError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckStep {
    Credentials,
    LoginToken,
    Webserver,
    Api,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckError {
    Login(LoginError),
    Unreachable(String),
    ApiRefused(u16),
    BadPassword,
    /// The server answered, but the body was not Airflow's JSON.
    WrongAnswer,
    /// 404 from an API call.
    NoApi,
    ServerError(u16),
    Refused(u16),
    /// Detail for the debug log only; never shown.
    Other(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckReport {
    pub ok: bool,
    pub failed_step: Option<CheckStep>,
    pub message: String,
    pub version: Option<String>,
    pub version_warning: Option<String>,
    pub dag_count: Option<usize>,
    /// The first DAG id the check listed: the role check's target.
    pub first_dag: Option<String>,
    /// The short reason for the errors page. Empty when `ok`.
    pub why: String,
    /// The failure may pass on its own.
    pub transient: bool,
}

/// The client call that failed. An MWAA `Version` failure is classified by its
/// error, because that call also performs the login; every other failure is
/// placed by the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Call {
    Health,
    Version,
    ListDags,
}

/// Maps a failed client call to the step that failed and a check error.
/// Nothing in the returned error is meant for the screen except status codes;
/// `Other` carries detail for the debug log only.
pub fn classify(mwaa: bool, call: Call, err: &ClientError) -> (CheckStep, CheckError) {
    if mwaa {
        classify_mwaa(err)
    } else {
        classify_plain(call, err)
    }
}

fn to_check_error(mwaa: bool, err: &ClientError) -> CheckError {
    match err {
        ClientError::Unauthorized if mwaa => CheckError::ApiRefused(401),
        ClientError::Unauthorized => CheckError::BadPassword,
        ClientError::Forbidden => CheckError::ApiRefused(403),
        ClientError::NotFound => CheckError::NoApi,
        ClientError::Http { status, .. } if (500..600).contains(status) => {
            CheckError::ServerError(*status)
        }
        ClientError::Http { status, .. } => CheckError::Refused(*status),
        ClientError::Timeout if mwaa => {
            CheckError::Login(LoginError::Unreachable("timed out".to_string()))
        }
        ClientError::Timeout => CheckError::Unreachable("timed out".to_string()),
        ClientError::Network(m) | ClientError::Connect(m) if mwaa => {
            CheckError::Login(LoginError::Unreachable(m.clone()))
        }
        ClientError::Network(m) | ClientError::Connect(m) => CheckError::Unreachable(m.clone()),
        ClientError::Decode(_) => CheckError::WrongAnswer,
        ClientError::Login(e) => CheckError::Login(e.clone()),
        ClientError::Unbounded | ClientError::NotAllowed(_) => {
            CheckError::Other(format!("{err:?}"))
        }
    }
}

fn classify_mwaa(err: &ClientError) -> (CheckStep, CheckError) {
    let step = match err {
        ClientError::Login(LoginError::CredentialsMissing(_) | LoginError::CredentialsExpired) => {
            CheckStep::Credentials
        }
        ClientError::Login(LoginError::AccessDenied | LoginError::EnvironmentNotFound { .. }) => {
            CheckStep::LoginToken
        }
        ClientError::Login(LoginError::Unreachable(_) | LoginError::Rejected(_))
        | ClientError::Network(_)
        | ClientError::Connect(_)
        | ClientError::Timeout => CheckStep::Webserver,
        _ => CheckStep::Api,
    };
    (step, to_check_error(true, err))
}

fn classify_plain(call: Call, err: &ClientError) -> (CheckStep, CheckError) {
    let step = match (call, err) {
        (Call::Health, ClientError::Unauthorized | ClientError::Forbidden) => CheckStep::Api,
        (Call::Health, _) => CheckStep::Webserver,
        _ => CheckStep::Api,
    };
    (step, to_check_error(false, err))
}

/// `host` is the webserver host for plain Airflow. `env` and `region` name the
/// MWAA environment and are used only by MWAA messages. `has_login` offers `A`
/// in the messages about missing or expired AWS credentials.
pub fn failure_message(
    _step: CheckStep,
    err: &CheckError,
    host: &str,
    env: &str,
    region: &str,
    has_login: bool,
) -> String {
    let fix = if has_login {
        "Press A to log in, or log in and press r"
    } else {
        "Log in, then press r"
    };
    match err {
        CheckError::Login(LoginError::CredentialsExpired) => {
            format!("AWS credentials expired. {fix}")
        }
        CheckError::Login(LoginError::CredentialsMissing(Some(p))) => {
            format!("No AWS credentials found for profile '{p}'. {fix}")
        }
        CheckError::Login(LoginError::CredentialsMissing(None)) => {
            format!("No AWS credentials found. {fix}")
        }
        CheckError::Login(LoginError::AccessDenied) => {
            "Your AWS identity can't open this MWAA environment".into()
        }
        CheckError::Login(LoginError::EnvironmentNotFound { .. }) => {
            format!("No MWAA environment named {env} in region {region}")
        }
        CheckError::Login(LoginError::Unreachable(_)) => {
            format!("Can't reach the MWAA webserver for {env} (VPN?)")
        }
        CheckError::Login(LoginError::Rejected(status)) => {
            format!("MWAA refused the login (HTTP {status}). Try again with r")
        }
        CheckError::Unreachable(_) => format!("{host} not answering"),
        CheckError::ApiRefused(_) => "Logged in, but Airflow refused API access".into(),
        CheckError::BadPassword => "Username or password rejected".into(),
        CheckError::WrongAnswer => {
            format!("{host} answered, but not like Airflow's API (wrong URL?)")
        }
        CheckError::NoApi => {
            format!("{host} has no Airflow API at /api/v1 (wrong URL, or the API is turned off)")
        }
        CheckError::ServerError(status) => {
            format!("Airflow returned an error (HTTP {status}). Try again with r")
        }
        CheckError::Refused(status) => format!("Airflow refused the request (HTTP {status})"),
        CheckError::Other(_) => {
            "Airflow gave an unexpected answer. Run with --debug for details".into()
        }
    }
}

fn major_minor(version: &str) -> Option<(u64, u64)> {
    let mut parts = version.trim().split('.');
    let major = parts.next()?.parse().ok()?;
    let minor: String = parts
        .next()?
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    Some((major, minor.parse().ok()?))
}

/// An unparseable version gives no warning.
pub fn version_warning(version: &str) -> Option<String> {
    if major_minor(version)? < (2, 10) {
        Some(format!(
            "Airflow {version} is older than 2.10. Some details may be missing."
        ))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(step: CheckStep, err: CheckError) -> String {
        failure_message(step, &err, "h:1", "env1", "eu-west-1", false)
    }

    fn creds(err: LoginError, has_login: bool) -> String {
        failure_message(
            CheckStep::Credentials,
            &CheckError::Login(err),
            "h:1",
            "env1",
            "eu-west-1",
            has_login,
        )
    }

    #[test]
    fn credential_messages_offer_a_only_with_a_login() {
        let cases = [
            (
                LoginError::CredentialsExpired,
                true,
                "AWS credentials expired. Press A to log in, or log in and press r",
            ),
            (
                LoginError::CredentialsExpired,
                false,
                "AWS credentials expired. Log in, then press r",
            ),
            (
                LoginError::CredentialsMissing(Some("p".into())),
                true,
                "No AWS credentials found for profile 'p'. Press A to log in, or log in and press r",
            ),
            (
                LoginError::CredentialsMissing(Some("p".into())),
                false,
                "No AWS credentials found for profile 'p'. Log in, then press r",
            ),
            (
                LoginError::CredentialsMissing(None),
                true,
                "No AWS credentials found. Press A to log in, or log in and press r",
            ),
            (
                LoginError::CredentialsMissing(None),
                false,
                "No AWS credentials found. Log in, then press r",
            ),
        ];
        for (err, has_login, expected) in cases {
            assert_eq!(
                creds(err.clone(), has_login),
                expected,
                "{err:?} {has_login}"
            );
        }
    }

    #[test]
    fn other_messages_ignore_the_login() {
        let denied = |has_login| {
            failure_message(
                CheckStep::LoginToken,
                &CheckError::Login(LoginError::AccessDenied),
                "h:1",
                "env1",
                "eu-west-1",
                has_login,
            )
        };
        assert_eq!(denied(true), denied(false));
    }

    #[test]
    fn access_denied_message() {
        assert_eq!(
            msg(
                CheckStep::LoginToken,
                CheckError::Login(LoginError::AccessDenied)
            ),
            "Your AWS identity can't open this MWAA environment"
        );
    }

    #[test]
    fn env_not_found_message() {
        let e = CheckError::Login(LoginError::EnvironmentNotFound {
            environment: "env1".into(),
            region: "eu-west-1".into(),
        });
        assert_eq!(
            msg(CheckStep::LoginToken, e),
            "No MWAA environment named env1 in region eu-west-1"
        );
    }

    #[test]
    fn webserver_unreachable_message() {
        assert_eq!(
            msg(
                CheckStep::Webserver,
                CheckError::Login(LoginError::Unreachable("x".into()))
            ),
            "Can't reach the MWAA webserver for env1 (VPN?)"
        );
        assert_eq!(
            msg(
                CheckStep::Webserver,
                CheckError::Login(LoginError::Rejected(502))
            ),
            "MWAA refused the login (HTTP 502). Try again with r"
        );
    }

    #[test]
    fn api_refused_message() {
        assert_eq!(
            msg(CheckStep::Api, CheckError::ApiRefused(403)),
            "Logged in, but Airflow refused API access"
        );
    }

    #[test]
    fn bad_password_message() {
        assert_eq!(
            msg(CheckStep::Api, CheckError::BadPassword),
            "Username or password rejected"
        );
    }

    #[test]
    fn plain_unreachable_message() {
        assert_eq!(
            msg(
                CheckStep::Webserver,
                CheckError::Unreachable("refused".into())
            ),
            "h:1 not answering"
        );
    }

    #[test]
    fn version_warning_below_2_10() {
        assert_eq!(
            version_warning("2.9.3"),
            Some("Airflow 2.9.3 is older than 2.10. Some details may be missing.".into())
        );
        assert_eq!(version_warning("2.10.1"), None);
        assert_eq!(version_warning("2.11.0"), None);
        assert_eq!(version_warning("3.0.0"), None);
        assert!(version_warning("1.10.15").is_some());
        assert_eq!(version_warning("garbage"), None);
        assert_eq!(version_warning("2.10.0rc1"), None);
    }

    #[test]
    fn classifies_mwaa_version_errors_by_error() {
        let c = |e| classify(true, Call::Version, &e);
        assert_eq!(
            c(ClientError::Login(LoginError::CredentialsExpired)).0,
            CheckStep::Credentials
        );
        assert_eq!(
            c(ClientError::Login(LoginError::CredentialsMissing(None))).0,
            CheckStep::Credentials
        );
        assert_eq!(
            c(ClientError::Login(LoginError::AccessDenied)).0,
            CheckStep::LoginToken
        );
        assert_eq!(
            c(ClientError::Login(LoginError::EnvironmentNotFound {
                environment: "e".into(),
                region: "r".into()
            }))
            .0,
            CheckStep::LoginToken
        );
        assert_eq!(
            c(ClientError::Login(LoginError::Rejected(500))).0,
            CheckStep::Webserver
        );
        assert_eq!(c(ClientError::Network("x".into())).0, CheckStep::Webserver);
        assert_eq!(
            c(ClientError::Timeout),
            (
                CheckStep::Webserver,
                CheckError::Login(LoginError::Unreachable("timed out".into()))
            )
        );
        assert_eq!(
            c(ClientError::Unauthorized),
            (CheckStep::Api, CheckError::ApiRefused(401))
        );
        assert_eq!(
            c(ClientError::Forbidden),
            (CheckStep::Api, CheckError::ApiRefused(403))
        );
    }

    #[test]
    fn classifies_plain_errors() {
        assert_eq!(
            classify(false, Call::Health, &ClientError::Timeout),
            (
                CheckStep::Webserver,
                CheckError::Unreachable("timed out".into())
            )
        );
        assert_eq!(
            classify(false, Call::Health, &ClientError::Network("x".into())),
            (CheckStep::Webserver, CheckError::Unreachable("x".into()))
        );
        assert_eq!(
            classify(false, Call::Version, &ClientError::Unauthorized),
            (CheckStep::Api, CheckError::BadPassword)
        );
        assert_eq!(
            classify(false, Call::ListDags, &ClientError::Forbidden),
            (CheckStep::Api, CheckError::ApiRefused(403))
        );
    }

    fn plain_msg(err: &ClientError, call: Call) -> String {
        let (step, e) = classify(false, call, err);
        failure_message(step, &e, "h:1", "", "", false)
    }

    #[test]
    fn decode_message() {
        assert_eq!(
            plain_msg(&ClientError::Decode("<html>".into()), Call::Version),
            "h:1 answered, but not like Airflow's API (wrong URL?)"
        );
    }

    #[test]
    fn not_found_message() {
        assert_eq!(
            plain_msg(&ClientError::NotFound, Call::ListDags),
            "h:1 has no Airflow API at /api/v1 (wrong URL, or the API is turned off)"
        );
    }

    #[test]
    fn http_5xx_and_4xx_messages() {
        let http = |status| ClientError::Http {
            status,
            body: "secret body".into(),
        };
        assert_eq!(
            plain_msg(&http(502), Call::ListDags),
            "Airflow returned an error (HTTP 502). Try again with r"
        );
        assert_eq!(
            plain_msg(&http(429), Call::ListDags),
            "Airflow refused the request (HTTP 429)"
        );
    }

    #[test]
    fn plain_health_401_and_403() {
        assert_eq!(
            plain_msg(&ClientError::Unauthorized, Call::Health),
            "Username or password rejected"
        );
        assert_eq!(
            plain_msg(&ClientError::Forbidden, Call::Health),
            "Logged in, but Airflow refused API access"
        );
    }

    #[test]
    fn other_has_a_fixed_message() {
        assert_eq!(
            msg(CheckStep::Api, CheckError::Other("details".into())),
            "Airflow gave an unexpected answer. Run with --debug for details"
        );
    }

    #[test]
    fn mwaa_login_failure_during_list_dags_keeps_its_step() {
        let (step, _) = classify(
            true,
            Call::ListDags,
            &ClientError::Login(LoginError::CredentialsExpired),
        );
        assert_eq!(step, CheckStep::Credentials);
        let (step, _) = classify(
            true,
            Call::ListDags,
            &ClientError::Login(LoginError::Rejected(500)),
        );
        assert_eq!(step, CheckStep::Webserver);
    }

    #[test]
    fn no_message_contains_debug_noise() {
        let errors = vec![
            ClientError::Unauthorized,
            ClientError::Forbidden,
            ClientError::NotFound,
            ClientError::Http {
                status: 500,
                body: "{\"x\":1}".into(),
            },
            ClientError::Network("{boom}".into()),
            ClientError::Decode("{bad}".into()),
            ClientError::Login(LoginError::Unreachable("{x}".into())),
            ClientError::Login(LoginError::Rejected(500)),
            ClientError::Unbounded,
        ];
        for mwaa in [true, false] {
            for call in [Call::Health, Call::Version, Call::ListDags] {
                for err in &errors {
                    let (step, e) = classify(mwaa, call, err);
                    let m = failure_message(step, &e, "h:1", "env1", "eu-west-1", false);
                    for bad in ["{", "}", "Http {", "Decode(", "Network(", "Unbounded"] {
                        assert!(!m.contains(bad), "{m:?} from {err:?}");
                    }
                }
            }
        }
    }
}
