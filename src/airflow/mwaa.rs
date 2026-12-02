use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_sdk_mwaa::error::{ProvideErrorMetadata, SdkError};
use reqwest::header::SET_COOKIE;

use super::client::{LoginError, WebLogin};

/// A session cookie older than this is replaced. MWAA expires it after 12 hours.
/// Covers the token request and the login POST together.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(60);

const SESSION_MAX_AGE: Duration = Duration::from_secs(11 * 60 * 60);

pub struct WebToken {
    pub token: String,
    /// A bare host (`x.airflow.eu-west-1.on.aws`). Tests may pass `http://127.0.0.1:PORT`.
    pub host: String,
}

#[async_trait]
pub trait WebTokenSource: Send + Sync {
    async fn create(&self) -> Result<WebToken, LoginError>;
}

pub type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

struct Cached {
    host: String,
    session: String,
    since: Instant,
}

/// `http` must not follow redirects: the login answers with a redirect that
/// carries the cookie.
pub struct MwaaSession {
    source: Arc<dyn WebTokenSource>,
    http: reqwest::Client,
    clock: Clock,
    cached: Mutex<Option<Cached>>,
    /// Held across a login so concurrent callers share one token request.
    login_gate: tokio::sync::Mutex<()>,
    /// Count of finished login attempts and the error of the latest one.
    /// A caller that waited on the gate while an attempt failed returns that
    /// error instead of starting its own attempt.
    last_attempt: Mutex<(u64, Option<LoginError>)>,
}

// Written by hand so `{:?}` never prints the cookie.
impl fmt::Debug for MwaaSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let signed_in = self.cached.lock().map(|c| c.is_some()).unwrap_or(false);
        f.debug_struct("MwaaSession")
            .field("signed_in", &signed_in)
            .finish_non_exhaustive()
    }
}

/// `https://` is added unless `host` already has a scheme.
pub fn origin(host: &str) -> String {
    if host.contains("://") {
        host.trim_end_matches('/').to_string()
    } else {
        format!("https://{host}")
    }
}

pub fn web_ui_url(host: &str, token: &str) -> String {
    format!(
        "{}/aws_mwaa/aws-console-sso?login=true#{token}",
        origin(host)
    )
}

impl MwaaSession {
    pub fn new(source: Arc<dyn WebTokenSource>, http: reqwest::Client, clock: Clock) -> Self {
        MwaaSession {
            source,
            http,
            clock,
            cached: Mutex::new(None),
            login_gate: tokio::sync::Mutex::new(()),
            last_attempt: Mutex::new((0, None)),
        }
    }

    /// Returns `(host, session cookie value)`, logging in when there is none
    /// or it is older than 11 hours.
    pub async fn cookie(&self) -> Result<(String, String), LoginError> {
        if let Some(c) = self.fresh() {
            return Ok(c);
        }
        let seen = self.last_attempt.lock().unwrap().0;
        let _gate = self.login_gate.lock().await;
        if let Some(c) = self.fresh() {
            return Ok(c);
        }
        {
            let last = self.last_attempt.lock().unwrap();
            if last.0 != seen
                && let Some(e) = &last.1
            {
                return Err(e.clone());
            }
        }
        let result = match tokio::time::timeout(LOGIN_TIMEOUT, self.attempt()).await {
            Ok(r) => r,
            Err(_) => Err(LoginError::Unreachable("AWS login timed out".into())),
        };
        let mut last = self.last_attempt.lock().unwrap();
        last.0 += 1;
        last.1 = result.as_ref().err().cloned();
        drop(last);
        let (host, session) = result?;
        *self.cached.lock().unwrap() = Some(Cached {
            host: host.clone(),
            session: session.clone(),
            since: (self.clock)(),
        });
        Ok((host, session))
    }

    async fn attempt(&self) -> Result<(String, String), LoginError> {
        let t = self.source.create().await?;
        let session = self.login(&t).await?;
        Ok((t.host, session))
    }

    fn fresh(&self) -> Option<(String, String)> {
        let guard = self.cached.lock().unwrap();
        let c = guard.as_ref()?;
        let age = (self.clock)().saturating_duration_since(c.since);
        (age < SESSION_MAX_AGE).then(|| (c.host.clone(), c.session.clone()))
    }

    async fn login(&self, t: &WebToken) -> Result<String, LoginError> {
        let resp = self
            .http
            .post(format!("{}/aws_mwaa/login", origin(&t.host)))
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(format!("token={}", urlencoding::encode(&t.token)))
            .send()
            .await
            .map_err(|e| LoginError::Unreachable(e.to_string()))?;
        let status = resp.status().as_u16();
        // Flask can set an anonymous session cookie on an error page
        if status >= 400 {
            return Err(LoginError::Rejected(status));
        }
        resp.headers()
            .get_all(SET_COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .filter_map(|v| v.strip_prefix("session="))
            .filter_map(|v| v.split(';').next())
            .find(|v| !v.is_empty())
            .map(String::from)
            .ok_or(LoginError::Rejected(status))
    }

    /// Drops the cached cookie only if it is still `cookie`. A cookie renewed
    /// by another caller in the meantime is kept.
    pub fn invalidate_if(&self, cookie: &str) {
        let mut cached = self.cached.lock().unwrap();
        if cached.as_ref().is_some_and(|c| c.session == cookie) {
            *cached = None;
        }
    }

    /// Mints a fresh token on every call.
    pub async fn web_ui_login_url(&self) -> Result<String, LoginError> {
        Ok(self.web_ui_login().await?.login_url)
    }

    /// Mints a fresh token on every call.
    pub async fn web_ui_login(&self) -> Result<WebLogin, LoginError> {
        let t = self.source.create().await?;
        Ok(WebLogin {
            origin: origin(&t.host),
            login_url: web_ui_url(&t.host, &t.token),
        })
    }
}

/// Where the SDK call was aimed. Used to fill in error details.
#[derive(Clone, Debug)]
pub struct AwsTarget {
    pub environment: String,
    pub region: String,
    pub profile: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SdkErrorKind {
    Construction,
    Timeout,
    Dispatch,
    Response,
    Service,
}

/// The one place AWS SDK errors become `LoginError`.
pub fn classify(
    code: Option<&str>,
    message: &str,
    kind: SdkErrorKind,
    target: &AwsTarget,
) -> LoginError {
    match code {
        Some(
            "ExpiredToken"
            | "ExpiredTokenException"
            | "RequestExpired"
            | "UnrecognizedClientException"
            | "InvalidClientTokenId"
            | "InvalidSignatureException"
            | "SignatureDoesNotMatch",
        ) => {
            return LoginError::CredentialsExpired;
        }
        Some("AccessDeniedException") => return LoginError::AccessDenied,
        Some("ResourceNotFoundException") => {
            return LoginError::EnvironmentNotFound {
                environment: target.environment.clone(),
                region: target.region.clone(),
            };
        }
        _ => {}
    }
    let before_send = matches!(kind, SdkErrorKind::Construction | SdkErrorKind::Dispatch);
    let lower = message.to_lowercase();
    if before_send && lower.contains("expired") {
        return LoginError::CredentialsExpired;
    }
    if before_send && lower.contains("credential") {
        return LoginError::CredentialsMissing(target.profile.clone());
    }
    LoginError::Unreachable(message.to_string())
}

pub(crate) fn classify_sdk<E: ProvideErrorMetadata + std::error::Error + 'static>(
    err: &SdkError<E>,
    target: &AwsTarget,
) -> LoginError {
    let kind = match err {
        SdkError::ConstructionFailure(_) => SdkErrorKind::Construction,
        SdkError::TimeoutError(_) => SdkErrorKind::Timeout,
        SdkError::DispatchFailure(_) => SdkErrorKind::Dispatch,
        SdkError::ResponseError(_) => SdkErrorKind::Response,
        SdkError::ServiceError(_) => SdkErrorKind::Service,
        _ => SdkErrorKind::Response,
    };
    let message = match (kind, err.message()) {
        (SdkErrorKind::Service, Some(m)) => m.to_string(),
        _ => display_chain(err),
    };
    classify(err.code(), &message, kind, target)
}

/// Joins an error and its sources with their `Display` text. Unlike
/// `DisplayErrorContext` it never includes the `Debug` dump of the response.
fn display_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut cur = err.source();
    while let Some(e) = cur {
        out.push_str(": ");
        out.push_str(&e.to_string());
        cur = e.source();
    }
    out
}

pub struct AwsWebTokenSource {
    target: AwsTarget,
}

impl AwsWebTokenSource {
    pub fn new(environment: String, region: String, profile: Option<String>) -> Self {
        AwsWebTokenSource {
            target: AwsTarget {
                environment,
                region,
                profile,
            },
        }
    }
}

#[async_trait]
impl WebTokenSource for AwsWebTokenSource {
    async fn create(&self) -> Result<WebToken, LoginError> {
        let t = &self.target;
        let mut loader = aws_config::defaults(BehaviorVersion::latest())
            .region(aws_config::Region::new(t.region.clone()));
        if let Some(p) = &t.profile {
            loader = loader.profile_name(p);
        }
        let client = aws_sdk_mwaa::Client::new(&loader.load().await);
        let out = client
            .create_web_login_token()
            .name(&t.environment)
            .send()
            .await
            .map_err(|e| classify_sdk(&e, t))?;
        match (out.web_token, out.web_server_hostname) {
            (Some(token), Some(host)) => Ok(WebToken { token, host }),
            _ => Err(LoginError::Unreachable(
                "AWS returned an incomplete web login token".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use wiremock::matchers::{body_string, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::airflow::auth::Auth;
    use crate::airflow::client::{AirflowClient, ClientError};
    use crate::airflow::v1::V1Client;

    const HEALTH: &str = include_str!("../../tests/fixtures/v1/health.json");

    struct FakeSource {
        host: String,
        calls: AtomicUsize,
        fail: Mutex<Option<LoginError>>,
    }

    impl FakeSource {
        fn new(host: &str) -> Arc<Self> {
            Arc::new(FakeSource {
                host: host.into(),
                calls: AtomicUsize::new(0),
                fail: Mutex::new(None),
            })
        }
    }

    #[async_trait]
    impl WebTokenSource for FakeSource {
        async fn create(&self) -> Result<WebToken, LoginError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::time::sleep(Duration::from_millis(30)).await;
            if let Some(e) = self.fail.lock().unwrap().clone() {
                return Err(e);
            }
            Ok(WebToken {
                token: if n == 1 {
                    "abc".into()
                } else {
                    format!("abc{n}")
                },
                host: self.host.clone(),
            })
        }
    }

    struct Harness {
        server: MockServer,
        source: Arc<FakeSource>,
        offset: Arc<AtomicU64>,
        session: Arc<MwaaSession>,
    }

    async fn harness() -> Harness {
        let server = MockServer::start().await;
        let source = FakeSource::new(&server.uri());
        let base = Instant::now();
        let offset = Arc::new(AtomicU64::new(0));
        let o = offset.clone();
        let clock: Clock = Arc::new(move || base + Duration::from_secs(o.load(Ordering::SeqCst)));
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let session = Arc::new(MwaaSession::new(source.clone(), http, clock));
        Harness {
            server,
            source,
            offset,
            session,
        }
    }

    fn login_ok(cookie: &str) -> ResponseTemplate {
        ResponseTemplate::new(302)
            .insert_header("Location", "/home")
            .insert_header("Set-Cookie", format!("session={cookie}; HttpOnly; Path=/"))
    }

    async fn mount_login(h: &Harness, cookie: &str) {
        Mock::given(method("POST"))
            .and(path("/aws_mwaa/login"))
            .respond_with(login_ok(cookie))
            .mount(&h.server)
            .await;
    }

    fn v1(h: &Harness) -> V1Client {
        V1Client::new(
            url::Url::parse("http://unused.invalid").unwrap(),
            Auth::Mwaa(h.session.clone()),
        )
    }

    fn health() -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_raw(HEALTH.to_string(), "application/json")
    }

    #[tokio::test]
    async fn login_posts_token_form_and_keeps_session_cookie() {
        let h = harness().await;
        Mock::given(method("POST"))
            .and(path("/aws_mwaa/login"))
            .and(body_string("token=abc"))
            .respond_with(login_ok("xyz"))
            .expect(1)
            .mount(&h.server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v1/health"))
            .and(header("Cookie", "session=xyz"))
            .respond_with(health())
            .expect(1)
            .mount(&h.server)
            .await;
        v1(&h).health().await.unwrap();
        let (host, session) = h.session.cookie().await.unwrap();
        assert_eq!(host, h.server.uri());
        assert_eq!(session, "xyz");
    }

    #[tokio::test]
    async fn reuses_cookie_within_11_hours() {
        let h = harness().await;
        mount_login(&h, "xyz").await;
        h.session.cookie().await.unwrap();
        h.offset.store(11 * 3600 - 1, Ordering::SeqCst);
        h.session.cookie().await.unwrap();
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn renews_after_11_hours() {
        let h = harness().await;
        mount_login(&h, "xyz").await;
        h.session.cookie().await.unwrap();
        h.offset.store(11 * 3600 + 60, Ordering::SeqCst);
        h.session.cookie().await.unwrap();
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn concurrent_cookie_calls_share_one_token_request() {
        let h = harness().await;
        mount_login(&h, "xyz").await;
        let (a, b) = tokio::join!(h.session.cookie(), h.session.cookie());
        assert_eq!(a.unwrap().1, "xyz");
        assert_eq!(b.unwrap().1, "xyz");
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn renews_once_on_401_then_retries() {
        let h = harness().await;
        Mock::given(method("POST"))
            .and(path("/aws_mwaa/login"))
            .and(body_string("token=abc"))
            .respond_with(login_ok("first"))
            .mount(&h.server)
            .await;
        Mock::given(method("POST"))
            .and(path("/aws_mwaa/login"))
            .and(body_string("token=abc2"))
            .respond_with(login_ok("second"))
            .mount(&h.server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v1/health"))
            .and(header("Cookie", "session=first"))
            .respond_with(ResponseTemplate::new(401))
            .expect(1)
            .mount(&h.server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v1/health"))
            .and(header("Cookie", "session=second"))
            .respond_with(health())
            .expect(1)
            .mount(&h.server)
            .await;
        v1(&h).health().await.unwrap();
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_401_write_logs_in_again_and_is_sent_twice_at_most() {
        use crate::airflow::client::AirflowWriter;
        use crate::airflow::v1_writer::V1Writer;
        let h = harness().await;
        Mock::given(method("POST"))
            .and(path("/aws_mwaa/login"))
            .and(body_string("token=abc"))
            .respond_with(login_ok("first"))
            .mount(&h.server)
            .await;
        Mock::given(method("POST"))
            .and(path("/aws_mwaa/login"))
            .and(body_string("token=abc2"))
            .respond_with(login_ok("second"))
            .mount(&h.server)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/api/v1/dags/d"))
            .and(header("Cookie", "session=first"))
            .respond_with(ResponseTemplate::new(401))
            .expect(1)
            .mount(&h.server)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/api/v1/dags/d"))
            .and(header("Cookie", "session=second"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                r#"{"dag_id":"d","fileloc":"/d.py","file_token":"t","is_paused":true}"#,
                "application/json",
            ))
            .expect(1)
            .mount(&h.server)
            .await;
        let dag = V1Writer::sharing(&v1(&h)).set_paused("d", true).await;
        assert!(dag.is_ok(), "{dag:?}");
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 2);
        let patches = h
            .server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == "PATCH")
            .count();
        assert_eq!(patches, 2);
    }

    #[tokio::test]
    async fn second_401_is_unauthorized_not_a_loop() {
        let h = harness().await;
        mount_login(&h, "xyz").await;
        Mock::given(method("GET"))
            .and(path("/api/v1/health"))
            .respond_with(ResponseTemplate::new(401))
            .expect(2)
            .mount(&h.server)
            .await;
        let err = v1(&h).health().await.unwrap_err();
        assert_eq!(err, ClientError::Unauthorized);
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn login_without_session_cookie_is_rejected() {
        let h = harness().await;
        Mock::given(method("POST"))
            .and(path("/aws_mwaa/login"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&h.server)
            .await;
        let err = h.session.cookie().await.unwrap_err();
        assert_eq!(err, LoginError::Rejected(200));
    }

    #[tokio::test]
    async fn the_web_login_sends_nothing_to_airflow() {
        let h = harness().await;
        let login = v1(&h).web_login().await.unwrap();
        assert!(login.login_url.contains("abc"));
        assert!(h.server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_cookie_on_an_error_response_is_not_a_login() {
        for status in [400, 403, 500] {
            let h = harness().await;
            Mock::given(method("POST"))
                .and(path("/aws_mwaa/login"))
                .respond_with(
                    ResponseTemplate::new(status)
                        .insert_header("Set-Cookie", "session=anonymous; HttpOnly; Path=/"),
                )
                .mount(&h.server)
                .await;
            let err = h.session.cookie().await.unwrap_err();
            assert_eq!(err, LoginError::Rejected(status));
        }
    }

    #[tokio::test]
    async fn token_source_failure_surfaces_as_login_error() {
        let h = harness().await;
        *h.source.fail.lock().unwrap() = Some(LoginError::CredentialsExpired);
        let err = v1(&h).health().await.unwrap_err();
        assert_eq!(err, ClientError::Login(LoginError::CredentialsExpired));
    }

    #[tokio::test]
    async fn web_ui_login_url_mints_a_fresh_token_each_call() {
        let h = harness().await;
        let a = h.session.web_ui_login_url().await.unwrap();
        let b = h.session.web_ui_login_url().await.unwrap();
        assert_ne!(a, b);
        assert!(a.ends_with("/aws_mwaa/aws-console-sso?login=true#abc"));
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn client_web_login_gives_the_origin_and_a_login_url_that_debug_hides() {
        let h = harness().await;
        let login = v1(&h).web_login().await.unwrap();
        assert!(
            login
                .login_url
                .ends_with("/aws_mwaa/aws-console-sso?login=true#abc")
        );
        assert!(login.login_url.starts_with(&login.origin));
        assert!(!login.origin.contains("aws-console-sso"));
        assert!(!format!("{login:?}").contains("abc"));
    }

    #[tokio::test]
    async fn debug_never_prints_the_cookie() {
        let h = harness().await;
        mount_login(&h, "supersecretcookie").await;
        h.session.cookie().await.unwrap();
        let shown = format!("{:?}", Auth::Mwaa(h.session.clone()));
        assert!(!shown.contains("supersecretcookie"));
        assert!(!shown.contains("abc"));
    }

    #[test]
    fn web_ui_url_format() {
        assert_eq!(
            web_ui_url("h", "t"),
            "https://h/aws_mwaa/aws-console-sso?login=true#t"
        );
    }

    fn target(profile: Option<&str>) -> AwsTarget {
        AwsTarget {
            environment: "prod-env".into(),
            region: "eu-west-1".into(),
            profile: profile.map(String::from),
        }
    }

    #[test]
    fn classify_maps_each_failure() {
        use SdkErrorKind::*;
        let t = target(Some("work"));
        let c = |code: Option<&str>, msg: &str, kind| classify(code, msg, kind, &t);

        assert_eq!(
            c(None, "failed to load credentials: no providers", Dispatch),
            LoginError::CredentialsMissing(Some("work".into()))
        );
        assert_eq!(
            classify(
                None,
                "the credential provider was not enabled",
                Construction,
                &target(None)
            ),
            LoginError::CredentialsMissing(None)
        );
        for code in [
            "ExpiredToken",
            "ExpiredTokenException",
            "RequestExpired",
            "UnrecognizedClientException",
            "InvalidClientTokenId",
            "InvalidSignatureException",
            "SignatureDoesNotMatch",
        ] {
            assert_eq!(
                c(Some(code), "x", Service),
                LoginError::CredentialsExpired,
                "{code}"
            );
        }
        assert_eq!(
            c(Some("AccessDeniedException"), "x", Service),
            LoginError::AccessDenied
        );
        assert_eq!(
            c(Some("ResourceNotFoundException"), "x", Service),
            LoginError::EnvironmentNotFound {
                environment: "prod-env".into(),
                region: "eu-west-1".into()
            }
        );
        assert!(
            matches!(c(None, "connect failed", Dispatch), LoginError::Unreachable(m) if m.contains("connect failed"))
        );
        assert!(matches!(
            c(None, "timed out", Timeout),
            LoginError::Unreachable(_)
        ));
        assert!(
            matches!(c(Some("InternalServerException"), "boom", Service), LoginError::Unreachable(m) if m.contains("boom"))
        );
        assert!(matches!(
            c(None, "garbled", Response),
            LoginError::Unreachable(_)
        ));
    }

    #[test]
    fn expired_sso_is_expired_not_missing() {
        let t = target(Some("work"));
        let sso = "dispatch failure: an error occurred while loading credentials: the SSO token has expired and cannot be refreshed";
        assert_eq!(
            classify(None, sso, SdkErrorKind::Dispatch, &t),
            LoginError::CredentialsExpired
        );
        let sts = "an error occurred while loading credentials: ExpiredToken: The security token included in the request is expired";
        assert_eq!(
            classify(None, sts, SdkErrorKind::Construction, &t),
            LoginError::CredentialsExpired
        );
    }

    #[test]
    fn sdk_messages_have_no_debug_noise() {
        let t = target(None);
        let io = std::io::Error::other("connection refused");
        let err: SdkError<
            aws_sdk_mwaa::operation::create_web_login_token::CreateWebLoginTokenError,
        > = SdkError::construction_failure(io);
        let LoginError::Unreachable(m) = classify_sdk(&err, &t) else {
            panic!("expected Unreachable");
        };
        assert!(m.contains("connection refused"), "{m}");
        assert!(!m.contains('{'), "{m}");
    }

    #[tokio::test]
    async fn concurrent_failures_make_one_token_request() {
        let h = harness().await;
        *h.source.fail.lock().unwrap() = Some(LoginError::Unreachable("vpn down".into()));
        let (a, b) = tokio::join!(h.session.cookie(), h.session.cookie());
        assert_eq!(a.unwrap_err(), LoginError::Unreachable("vpn down".into()));
        assert_eq!(b.unwrap_err(), LoginError::Unreachable("vpn down".into()));
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 1);
        // A later call tries again.
        assert!(h.session.cookie().await.is_err());
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn invalidate_if_keeps_a_newer_cookie() {
        let h = harness().await;
        mount_login(&h, "new").await;
        h.session.cookie().await.unwrap();
        h.session.invalidate_if("old");
        h.session.cookie().await.unwrap();
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 1);
        h.session.invalidate_if("new");
        h.session.cookie().await.unwrap();
        assert_eq!(h.source.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_token_source_times_out() {
        struct Hang;
        #[async_trait]
        impl WebTokenSource for Hang {
            async fn create(&self) -> Result<WebToken, LoginError> {
                std::future::pending().await
            }
        }
        let clock: Clock = Arc::new(Instant::now);
        let s = MwaaSession::new(Arc::new(Hang), reqwest::Client::new(), clock);
        assert_eq!(
            s.cookie().await.unwrap_err(),
            LoginError::Unreachable("AWS login timed out".into())
        );
    }
}
