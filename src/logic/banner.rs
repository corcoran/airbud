use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::airflow::client::ClientError;
use crate::airflow::v1::REQUEST_TIMEOUT;
use crate::logic::format::clock;
use crate::logic::startup::{CheckError, CheckStep, failure_message};
use crate::model::{Access, InstanceStatus};

/// Where an instance is, for messages that name it.
pub struct Target<'a> {
    pub host: &'a str,
    pub env: &'a str,
    pub region: &'a str,
    /// The instance has a `login`, so `A` can fix a credentials failure.
    pub has_login: bool,
}

/// The yellow line shown when a refresh fails. Login problems use the same
/// words as the startup check; everything else is one fixed sentence per
/// error kind, so no server text or detail reaches the screen.
pub fn refresh_banner(
    error: &ClientError,
    target: &Target,
    last_refreshed: Option<DateTime<Utc>>,
    tz: Tz,
) -> String {
    if let ClientError::Login(_) = error {
        return login_message(error, target);
    }
    let short = short_phrase(error);
    match last_refreshed {
        Some(t) => format!(
            "Couldn't refresh: {short}. The data is from {}.",
            clock(t, tz)
        ),
        None => format!("Couldn't refresh: {short}. Nothing has loaded yet."),
    }
}

/// What the instance list says about one instance. A failed refresh (`stale_age`
/// is the time since the last good one) wins over a good check.
pub fn instance_status(
    status: &InstanceStatus,
    access: Access,
    failing: usize,
    stale_age: Option<&str>,
) -> String {
    if let Some(age) = stale_age {
        return format!("stale · last updated {age}");
    }
    match status {
        InstanceStatus::NotChecked => "not checked yet".to_string(),
        InstanceStatus::Checking(_) => "checking".to_string(),
        InstanceStatus::Ok { .. } => {
            let mut text = "connected".to_string();
            if let Some(label) = access_label(access) {
                text.push_str(&format!(" · {label}"));
            }
            if failing > 0 {
                text.push_str(&format!(" · {failing} failing"));
            }
            text
        }
        InstanceStatus::Failed(reason) => format!("failed · {reason}"),
    }
}

/// The short word for an instance airbud can't change: shown after its name.
pub fn access_label(access: Access) -> Option<&'static str> {
    match access {
        Access::Writable => None,
        Access::ReadOnlyConfig => Some("read-only"),
        Access::ViewOnlyRole => Some("view only"),
    }
}

/// Help's first line when the write keys are hidden, saying why.
pub fn access_note(access: Access) -> Option<&'static str> {
    match access {
        Access::Writable => None,
        Access::ReadOnlyConfig => Some("This instance is read-only in your config."),
        Access::ViewOnlyRole => Some("Your Airflow role can only view this instance."),
    }
}

/// The banner for a refresh whose DAG list arrived but another part failed.
pub fn partial_banner(error: &ClientError, target: &Target) -> String {
    if let ClientError::Login(_) = error {
        return login_message(error, target);
    }
    format!("Some details didn't refresh: {}.", short_phrase(error))
}

/// One line for a DAG whose details could not be loaded.
pub fn details_banner(error: &ClientError, target: &Target) -> String {
    if let ClientError::Login(_) = error {
        return login_message(error, target);
    }
    format!("Couldn't load this DAG: {}.", short_phrase(error))
}

/// One line for a panel or overlay load that failed. `what` names it, like `the task instance`.
pub fn panel_banner(what: &str, error: &ClientError, target: &Target) -> String {
    if let ClientError::Login(_) = error {
        return login_message(error, target);
    }
    format!("Couldn't load {what}: {}.", short_phrase(error))
}

fn login_message(error: &ClientError, target: &Target) -> String {
    let ClientError::Login(e) = error else {
        unreachable!("only called for login errors")
    };
    failure_message(
        CheckStep::Credentials,
        &CheckError::Login(e.clone()),
        target.host,
        target.env,
        target.region,
        target.has_login,
    )
}

pub fn short_phrase(error: &ClientError) -> String {
    match error {
        ClientError::Unauthorized => "Airflow rejected the login".to_string(),
        ClientError::Forbidden => "Airflow refused access".to_string(),
        ClientError::NotFound => "Airflow doesn't have that page".to_string(),
        ClientError::Http { status, .. } => format!("Airflow returned an error (HTTP {status})"),
        ClientError::Timeout => format!("timed out after {} s", REQUEST_TIMEOUT.as_secs()),
        ClientError::Network(_) | ClientError::Connect(_) => "can't reach Airflow".to_string(),
        ClientError::NotAllowed(_) => "airbud refused to send it".to_string(),
        ClientError::Decode(_) => "Airflow sent something unexpected".to_string(),
        ClientError::Unbounded => "airbud refused to send an unbounded request".to_string(),
        ClientError::Login(_) => "can't log in".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::LoginError;
    use chrono::TimeZone;

    const T: Target = Target {
        host: "h:1",
        env: "env1",
        region: "eu-west-1",
        has_login: false,
    };

    #[test]
    fn connected_names_the_access() {
        let ok = InstanceStatus::Ok {
            dag_count: 3,
            version: "2.10.5".into(),
        };
        let status = |access, failing| instance_status(&ok, access, failing, None);
        assert_eq!(status(Access::ViewOnlyRole, 0), "connected · view only");
        assert_eq!(
            status(Access::ViewOnlyRole, 2),
            "connected · view only · 2 failing"
        );
        assert_eq!(status(Access::ReadOnlyConfig, 0), "connected · read-only");
        assert_eq!(status(Access::Writable, 0), "connected");
        assert_eq!(
            instance_status(&ok, Access::ViewOnlyRole, 2, Some("5m ago")),
            "stale · last updated 5m ago"
        );
        assert_eq!(
            instance_status(
                &InstanceStatus::Failed("no answer".into()),
                Access::ViewOnlyRole,
                0,
                None
            ),
            "failed · no answer"
        );
    }

    #[test]
    fn access_note_texts() {
        assert_eq!(
            access_note(Access::ViewOnlyRole),
            Some("Your Airflow role can only view this instance.")
        );
        assert_eq!(
            access_note(Access::ReadOnlyConfig),
            Some("This instance is read-only in your config.")
        );
        assert_eq!(access_note(Access::Writable), None);
    }

    #[test]
    fn instance_status_copy() {
        let ok = InstanceStatus::Ok {
            dag_count: 3,
            version: "2.10.5".into(),
        };
        assert_eq!(
            instance_status(&InstanceStatus::NotChecked, Access::Writable, 0, None),
            "not checked yet"
        );
        assert_eq!(
            instance_status(
                &InstanceStatus::Checking(CheckStep::Api),
                Access::Writable,
                0,
                None
            ),
            "checking"
        );
        assert_eq!(instance_status(&ok, Access::Writable, 0, None), "connected");
        assert_eq!(
            instance_status(&ok, Access::Writable, 2, None),
            "connected · 2 failing"
        );
        assert_eq!(
            instance_status(
                &InstanceStatus::Failed("no answer".into()),
                Access::Writable,
                0,
                None
            ),
            "failed · no answer"
        );
        assert_eq!(
            instance_status(&ok, Access::Writable, 2, Some("5m ago")),
            "stale · last updated 5m ago"
        );
    }

    fn at() -> Option<DateTime<Utc>> {
        Some(Utc.with_ymd_and_hms(2026, 11, 28, 10, 42, 0).unwrap())
    }

    #[test]
    fn panel_banner_names_what_failed() {
        assert_eq!(
            panel_banner("the XCom keys", &ClientError::Forbidden, &T),
            "Couldn't load the XCom keys: Airflow refused access."
        );
    }

    #[test]
    fn a_timeout_says_how_long_it_waited() {
        let text = partial_banner(&ClientError::Timeout, &T);
        assert!(text.contains("timed out after 30 s"), "{text}");
        assert!(!text.contains("can't reach"), "{text}");
    }

    #[test]
    fn a_details_failure_is_one_fixed_sentence_without_server_text() {
        let text = details_banner(&ClientError::Network("secret detail".into()), &T);
        assert!(text.starts_with("Couldn't load this DAG: "), "{text}");
        assert!(!text.contains("secret"), "{text}");
        let login = details_banner(&ClientError::Login(LoginError::CredentialsExpired), &T);
        assert!(login.starts_with("AWS credentials expired"), "{login}");
    }

    #[test]
    fn connect_reads_like_network_and_a_refusal_has_its_own_phrase() {
        assert_eq!(
            short_phrase(&ClientError::Connect("x".into())),
            short_phrase(&ClientError::Network("x".into()))
        );
        assert_eq!(
            short_phrase(&ClientError::NotAllowed("PATCH /dags/x".into())),
            "airbud refused to send it"
        );
    }

    #[test]
    fn login_errors_use_the_startup_wording() {
        let text = refresh_banner(
            &ClientError::Login(LoginError::CredentialsExpired),
            &T,
            at(),
            Tz::UTC,
        );
        assert_eq!(text, "AWS credentials expired. Log in, then press r");
        let with_login = Target {
            has_login: true,
            ..T
        };
        let text = refresh_banner(
            &ClientError::Login(LoginError::CredentialsExpired),
            &with_login,
            at(),
            Tz::UTC,
        );
        assert_eq!(
            text,
            "AWS credentials expired. Press A to log in, or log in and press r"
        );
    }

    #[test]
    fn other_errors_get_a_fixed_phrase_and_the_time() {
        let text = refresh_banner(
            &ClientError::Network("secret detail".into()),
            &T,
            at(),
            Tz::UTC,
        );
        assert_eq!(
            text,
            "Couldn't refresh: can't reach Airflow. The data is from 10:42."
        );
    }

    #[test]
    fn time_is_in_the_display_zone() {
        let text = refresh_banner(&ClientError::Unauthorized, &T, at(), Tz::Europe__Berlin);
        assert!(text.ends_with("The data is from 11:42."), "{text}");
    }

    #[test]
    fn never_when_nothing_was_loaded() {
        let text = refresh_banner(&ClientError::Forbidden, &T, None, Tz::UTC);
        assert!(text.ends_with("Nothing has loaded yet."), "{text}");
    }

    #[test]
    fn bodies_and_details_never_appear() {
        for error in [
            ClientError::Http {
                status: 500,
                body: "SECRET-BODY".into(),
            },
            ClientError::Decode("SECRET-DECODE".into()),
            ClientError::Network("SECRET-NET".into()),
        ] {
            let text = refresh_banner(&error, &T, at(), Tz::UTC);
            assert!(!text.contains("SECRET"), "{text}");
        }
    }

    #[test]
    fn partial_banner_says_details_and_no_time() {
        let text = partial_banner(&ClientError::Forbidden, &T);
        assert_eq!(text, "Some details didn't refresh: Airflow refused access.");
        let text = partial_banner(&ClientError::Decode("SECRET".into()), &T);
        assert!(
            !text.contains("SECRET") && !text.contains("The data is from"),
            "{text}"
        );
    }

    #[test]
    fn an_unbounded_request_names_airbud_as_the_refuser() {
        assert_eq!(
            short_phrase(&ClientError::Unbounded),
            "airbud refused to send an unbounded request"
        );
        assert_eq!(
            ClientError::Unbounded.to_string(),
            "airbud refused to list task instances without bounds."
        );
    }

    #[test]
    fn http_errors_name_the_status() {
        let text = refresh_banner(
            &ClientError::Http {
                status: 503,
                body: String::new(),
            },
            &T,
            at(),
            Tz::UTC,
        );
        assert!(text.contains("HTTP 503"), "{text}");
    }
}
