//! The list of requests the HTTP client may send. `V1Client::send` checks
//! every built request here before it goes out, so a bug in a caller cannot
//! turn a read into a write.

use reqwest::Method;

use super::client::ClientError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Read,
    Write,
}

/// `path` is the part after `/api/v1`, still percent-encoded. The server
/// decodes it before routing, so the Write lane checks the decoded DAG id.
pub fn check(
    lane: Lane,
    method: &Method,
    path: &str,
    query: Option<&str>,
) -> Result<(), ClientError> {
    let ok = match lane {
        Lane::Read => {
            *method == Method::GET
                || (*method == Method::POST
                    && matches!(
                        path,
                        "/dags/~/dagRuns/list" | "/dags/~/dagRuns/~/taskInstances/list"
                    ))
        }
        Lane::Write => {
            let pause = *method == Method::PATCH
                && query == Some("update_mask=is_paused")
                && path.strip_prefix("/dags/").is_some_and(one_dag);
            let post_under_dag = |suffix: &str| {
                *method == Method::POST
                    && query.is_none()
                    && path
                        .strip_prefix("/dags/")
                        .and_then(|rest| rest.strip_suffix(suffix))
                        .is_some_and(one_dag)
            };
            pause || post_under_dag("/dagRuns") || post_under_dag("/clearTaskInstances")
        }
    };
    if ok {
        Ok(())
    } else {
        Err(ClientError::NotAllowed(format!("{method} {path}")))
    }
}

/// One DAG id, as the server will decode it: not empty, not `~` (every DAG),
/// and no `/` that would route somewhere else.
fn one_dag(encoded: &str) -> bool {
    urlencoding::decode(encoded)
        .ok()
        .is_some_and(|id| !id.is_empty() && id != "~" && !id.contains('/'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::Method;

    fn refused(r: Result<(), ClientError>) -> bool {
        matches!(r, Err(ClientError::NotAllowed(_)))
    }

    #[test]
    fn the_read_lane_allows_gets_and_two_posts() {
        assert!(check(Lane::Read, &Method::GET, "/dags/x/details", None).is_ok());
        assert!(check(Lane::Read, &Method::POST, "/dags/~/dagRuns/list", None).is_ok());
        assert!(
            check(
                Lane::Read,
                &Method::POST,
                "/dags/~/dagRuns/~/taskInstances/list",
                None
            )
            .is_ok()
        );
        assert!(refused(check(
            Lane::Read,
            &Method::POST,
            "/dags/x/dagRuns",
            None
        )));
        assert!(refused(check(
            Lane::Read,
            &Method::PATCH,
            "/dags/x",
            Some("update_mask=is_paused")
        )));
        assert!(refused(check(
            Lane::Read,
            &Method::DELETE,
            "/variables/k",
            None
        )));
    }

    #[test]
    fn the_write_lane_allows_only_pause_and_trigger() {
        assert!(check(Lane::Write, &Method::POST, "/dags/a%20b/dagRuns", None).is_ok());
        for (m, p, q) in [
            (Method::POST, "/dags/~/dagRuns", None),
            (Method::POST, "/dags//dagRuns", None),
            (Method::POST, "/dags/a%2Fb/dagRuns", None),
            (Method::POST, "/dags/x/dagRuns", Some("x=1")),
            (Method::POST, "/dags/x/dagRuns/list", None),
            (Method::DELETE, "/dags/x/dagRuns/r", None),
            (
                Method::PATCH,
                "/dags/x/dagRuns",
                Some("update_mask=is_paused"),
            ),
        ] {
            assert!(refused(check(Lane::Write, &m, p, q)), "{m} {p} {q:?}");
        }
        assert!(refused(check(
            Lane::Read,
            &Method::POST,
            "/dags/x/dagRuns",
            None
        )));
    }

    #[test]
    fn the_write_lane_allows_pause_trigger_and_clear() {
        assert!(
            check(
                Lane::Write,
                &Method::POST,
                "/dags/a%20b/clearTaskInstances",
                None
            )
            .is_ok()
        );
        for (m, p, q) in [
            (Method::POST, "/dags/~/clearTaskInstances", None),
            (Method::POST, "/dags//clearTaskInstances", None),
            (Method::POST, "/dags/a%2Fb/clearTaskInstances", None),
            (Method::POST, "/dags/x/clearTaskInstances", Some("x=1")),
            (Method::PATCH, "/dags/x/clearTaskInstances", None),
            (Method::POST, "/dags/x/dagRuns/r/clear", None),
        ] {
            assert!(refused(check(Lane::Write, &m, p, q)), "{m} {p} {q:?}");
        }
        assert!(refused(check(
            Lane::Read,
            &Method::POST,
            "/dags/x/clearTaskInstances",
            None
        )));
    }

    #[test]
    fn the_write_lane_allows_only_the_pause_patch() {
        let mask = Some("update_mask=is_paused");
        assert!(check(Lane::Write, &Method::PATCH, "/dags/a%20b", mask).is_ok());
        for (m, p, q) in [
            (Method::PATCH, "/dags", mask),
            (Method::PATCH, "/dags/", mask),
            (Method::PATCH, "/dags/~", mask),
            (Method::PATCH, "/dags/x", None),
            (Method::PATCH, "/dags/x", Some("update_mask=is_paused,tags")),
            (Method::GET, "/dags/x", None),
            (Method::PATCH, "/dags/x/dagRuns/r", mask),
            (Method::PATCH, "/dags/a%2Fb", mask),
            (Method::PATCH, "/dags/a%2fb", mask),
            (Method::PATCH, "/dags/%7E", mask),
            (Method::PATCH, "/dags/%7e", mask),
            (Method::PATCH, "/dags/%FF", mask),
        ] {
            assert!(refused(check(Lane::Write, &m, p, q)), "{m} {p} {q:?}");
        }
    }
}
