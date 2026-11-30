//! Where discovery gets its list of MWAA environments: the real AWS SDK, or a
//! fake read from JSON for tests.

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_config::profile::credentials::ProfileFileCredentialsProvider;
use aws_config::provider_config::ProviderConfig;

use crate::airflow::client::LoginError;
use crate::airflow::mwaa::{AwsTarget, classify_sdk};
use crate::logic::discover::{
    CredentialSource, Found, Listing, ScanFailure, credential_source, profile_names,
};

#[async_trait]
pub trait EnvironmentSource: Send + Sync {
    /// Profile names in file order. `["default"]` when there are none.
    async fn profiles(&self) -> Vec<String>;
    async fn region_of(&self, profile: &str) -> Option<String>;
    /// The environments in one region. One that can't be read is skipped and counted.
    async fn list(&self, profile: &str, region: &str) -> Result<Listing, ScanFailure>;
}

pub fn scan_failure(e: LoginError) -> ScanFailure {
    match e {
        LoginError::CredentialsMissing(_) => ScanFailure::NoCredentials,
        LoginError::CredentialsExpired => ScanFailure::Expired,
        LoginError::AccessDenied => ScanFailure::NotAllowed,
        LoginError::Unreachable(m) => ScanFailure::Other(m),
        other => ScanFailure::Other(other.to_string()),
    }
}

/// The region is the 4th `:` field of an ARN.
fn arn_region(arn: &str) -> String {
    arn.split(':').nth(3).unwrap_or_default().to_string()
}

/// The real source. Finds the AWS files the way the AWS CLI does.
pub struct AwsEnvironmentSource;

fn read_aws_file(var: &str, default_name: &str) -> String {
    let path = match std::env::var_os(var) {
        Some(p) if !p.is_empty() => std::path::PathBuf::from(p),
        _ => match dirs::home_dir() {
            Some(h) => h.join(".aws").join(default_name),
            None => return String::new(),
        },
    };
    std::fs::read_to_string(path).unwrap_or_default()
}

/// The AWS config and credentials files, each empty when missing.
fn read_aws_files() -> (String, String) {
    (
        read_aws_file("AWS_CONFIG_FILE", "config"),
        read_aws_file("AWS_SHARED_CREDENTIALS_FILE", "credentials"),
    )
}

#[async_trait]
impl EnvironmentSource for AwsEnvironmentSource {
    async fn profiles(&self) -> Vec<String> {
        let (config, credentials) = read_aws_files();
        profile_names(&config, &credentials)
    }

    async fn region_of(&self, profile: &str) -> Option<String> {
        let cfg = aws_config::defaults(BehaviorVersion::latest())
            .profile_name(profile)
            .load()
            .await;
        cfg.region().map(|r| r.to_string())
    }

    async fn list(&self, profile: &str, region: &str) -> Result<Listing, ScanFailure> {
        let target = AwsTarget {
            environment: String::new(),
            region: region.to_string(),
            profile: Some(profile.to_string()),
        };
        let mut loader = aws_config::defaults(BehaviorVersion::latest())
            .profile_name(profile)
            .region(aws_config::Region::new(region.to_string()));
        let (config, credentials) = read_aws_files();
        if credential_source(&config, &credentials, profile) == CredentialSource::ProfileFiles {
            // The provider needs a region: assume-role profiles build their STS client from it
            // and fail with "Missing Region" without one.
            let provider_config = ProviderConfig::without_region()
                .with_region(Some(aws_config::Region::new(region.to_string())));
            loader = loader.credentials_provider(
                ProfileFileCredentialsProvider::builder()
                    .configure(&provider_config)
                    .profile_name(profile)
                    .build(),
            );
        }
        let cfg = loader.load().await;
        let client = aws_sdk_mwaa::Client::new(&cfg);
        let mut names = Vec::new();
        let mut pages = client.list_environments().into_paginator().send();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| scan_failure(classify_sdk(&e, &target)))?;
            names.extend(page.environments);
        }
        let mut listing = Listing::default();
        for name in names {
            let Ok(out) = client.get_environment().name(&name).send().await else {
                listing.skipped += 1;
                continue;
            };
            let Some(env) = out.environment else {
                listing.skipped += 1;
                continue;
            };
            let arn = env.arn.unwrap_or_default();
            listing.found.push(Found {
                region: arn_region(&arn),
                arn,
                name,
                airflow_version: env.airflow_version.unwrap_or_default(),
                status: env
                    .status
                    .map(|s| s.as_str().to_string())
                    .unwrap_or_default(),
                profile: profile.to_string(),
            });
        }
        Ok(listing)
    }
}

#[cfg(any(test, feature = "test-support", feature = "e2e"))]
pub use fake::FakeEnvironmentSource;

#[cfg(any(test, feature = "test-support", feature = "e2e"))]
mod fake {
    use std::collections::{HashMap, HashSet};

    use anyhow::Context;
    use async_trait::async_trait;
    use serde::Deserialize;

    use super::{EnvironmentSource, arn_region};
    use crate::logic::discover::{Found, Listing, ScanFailure};

    #[derive(Deserialize)]
    struct FakeEnv {
        arn: String,
        name: String,
        airflow_version: String,
        status: String,
        /// Any value makes reading this environment fail.
        #[serde(default)]
        get: Option<String>,
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum FakeResult {
        Envs(Vec<FakeEnv>),
        Failure(String),
    }

    #[derive(Deserialize, Default)]
    struct FakeFile {
        #[serde(default)]
        profiles: Vec<String>,
        #[serde(default)]
        regions: HashMap<String, String>,
        #[serde(default)]
        results: HashMap<String, FakeResult>,
        #[serde(default)]
        hang: Vec<String>,
    }

    /// Answers from a JSON description. Result keys are `profile/region`. A
    /// result is a list of environments or one of "missing", "expired",
    /// "denied". An environment with a `get` field can't be read and is
    /// skipped. A key with no result lists nothing. A profile in `hang` never
    /// answers; a `profile/region` in `hang` never lists.
    pub struct FakeEnvironmentSource {
        file: FakeFile,
        hang: HashSet<String>,
    }

    impl FakeEnvironmentSource {
        pub fn from_json(text: &str) -> anyhow::Result<Self> {
            let file: FakeFile =
                serde_json::from_str(text).context("bad fake environment source")?;
            let hang = file.hang.iter().cloned().collect();
            Ok(FakeEnvironmentSource { file, hang })
        }
    }

    #[async_trait]
    impl EnvironmentSource for FakeEnvironmentSource {
        async fn profiles(&self) -> Vec<String> {
            if self.file.profiles.is_empty() {
                vec!["default".to_string()]
            } else {
                self.file.profiles.clone()
            }
        }

        async fn region_of(&self, profile: &str) -> Option<String> {
            if self.hang.contains(profile) {
                std::future::pending::<()>().await;
            }
            self.file.regions.get(profile).cloned()
        }

        async fn list(&self, profile: &str, region: &str) -> Result<Listing, ScanFailure> {
            if self.hang.contains(profile) || self.hang.contains(&format!("{profile}/{region}")) {
                std::future::pending::<()>().await;
            }
            match self.file.results.get(&format!("{profile}/{region}")) {
                None => Ok(Listing::default()),
                Some(FakeResult::Envs(envs)) => Ok(Listing {
                    found: envs
                        .iter()
                        .filter(|e| e.get.is_none())
                        .map(|e| Found {
                            arn: e.arn.clone(),
                            name: e.name.clone(),
                            region: arn_region(&e.arn),
                            airflow_version: e.airflow_version.clone(),
                            status: e.status.clone(),
                            profile: profile.to_string(),
                        })
                        .collect(),
                    skipped: envs.iter().filter(|e| e.get.is_some()).count(),
                }),
                Some(FakeResult::Failure(word)) => Err(match word.as_str() {
                    "missing" => ScanFailure::NoCredentials,
                    "expired" => ScanFailure::Expired,
                    "denied" => ScanFailure::NotAllowed,
                    other => ScanFailure::Other(other.to_string()),
                }),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::LoginError;
    use crate::logic::discover::ScanFailure;

    #[test]
    fn scan_failure_maps_login_errors() {
        assert_eq!(
            scan_failure(LoginError::CredentialsMissing(Some("p".into()))),
            ScanFailure::NoCredentials
        );
        assert_eq!(
            scan_failure(LoginError::CredentialsExpired),
            ScanFailure::Expired
        );
        assert_eq!(
            scan_failure(LoginError::AccessDenied),
            ScanFailure::NotAllowed
        );
        assert_eq!(
            scan_failure(LoginError::Unreachable("boom".into())),
            ScanFailure::Other("boom".into())
        );
        assert_eq!(
            scan_failure(LoginError::Rejected(403)),
            ScanFailure::Other(LoginError::Rejected(403).to_string())
        );
    }

    #[tokio::test]
    async fn fake_reads_json() {
        let src = FakeEnvironmentSource::from_json(
            r#"{"profiles":["default","sandbox"],"regions":{"default":"us-east-1"},
            "results":{"default/us-east-1":[{"arn":"arn:aws:airflow:us-east-1:1:environment/prod",
            "name":"prod","airflow_version":"2.10.3","status":"AVAILABLE"}],
            "sandbox/us-east-1":"expired","a/b":"missing","c/d":"denied"},"hang":["slow"]}"#,
        )
        .unwrap();
        assert_eq!(src.profiles().await, vec!["default", "sandbox"]);
        assert_eq!(src.region_of("default").await.as_deref(), Some("us-east-1"));
        assert_eq!(src.region_of("sandbox").await, None);
        let listing = src.list("default", "us-east-1").await.unwrap();
        assert_eq!(listing.skipped, 0);
        let found = listing.found;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].name, "prod");
        assert_eq!(found[0].region, "us-east-1");
        assert_eq!(found[0].profile, "default");
        assert_eq!(
            src.list("sandbox", "us-east-1").await,
            Err(ScanFailure::Expired)
        );
        assert_eq!(src.list("a", "b").await, Err(ScanFailure::NoCredentials));
        assert_eq!(src.list("c", "d").await, Err(ScanFailure::NotAllowed));
        let hung =
            tokio::time::timeout(std::time::Duration::from_millis(50), src.region_of("slow")).await;
        assert!(hung.is_err());
    }

    #[tokio::test]
    async fn fake_skips_an_environment_it_cannot_get() {
        let src = FakeEnvironmentSource::from_json(
            r#"{"results":{"default/r":[
            {"arn":"arn:aws:airflow:r:1:environment/a","name":"a","airflow_version":"2.10.3","status":"AVAILABLE"},
            {"arn":"arn:aws:airflow:r:1:environment/b","name":"b","airflow_version":"2.10.3","status":"AVAILABLE","get":"denied"}]}}"#,
        )
        .unwrap();
        let listing = src.list("default", "r").await.unwrap();
        assert_eq!(listing.skipped, 1);
        let names: Vec<_> = listing.found.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["a"]);
    }

    #[tokio::test]
    async fn fake_hangs_one_region_only() {
        let src =
            FakeEnvironmentSource::from_json(r#"{"regions":{"p":"r1"},"hang":["p/r2"]}"#).unwrap();
        assert_eq!(src.region_of("p").await.as_deref(), Some("r1"));
        assert!(src.list("p", "r1").await.is_ok());
        let hung =
            tokio::time::timeout(std::time::Duration::from_millis(50), src.list("p", "r2")).await;
        assert!(hung.is_err());
    }

    #[tokio::test]
    async fn fake_without_profiles_means_default() {
        let src = FakeEnvironmentSource::from_json("{}").unwrap();
        assert_eq!(src.profiles().await, vec!["default"]);
    }
}
