//! The `discover` command: scans AWS profiles for MWAA environments.

use std::io::{BufRead, Write};
use std::path::Path;
use std::time::Duration;

use anyhow::Context;

use crate::airflow::discover::EnvironmentSource;
use crate::files;
use crate::logic::discover::{
    Candidate, Found, LOGIN_HINT, Offer, ProfileReport, ScanFailure, Selection, candidates,
    check_insertion, edit_note, entry_yaml, existing_from_yaml, insert_instances, new_config_text,
    parse_selection, prompt, render_header, render_list, render_report,
};

pub const PROFILE_TIMEOUT: Duration = Duration::from_secs(10);

/// `only` without repeats when it names any profile, otherwise every profile
/// the source lists.
pub async fn profiles_to_scan(source: &dyn EnvironmentSource, only: &[String]) -> Vec<String> {
    if only.is_empty() {
        return source.profiles().await;
    }
    let mut profiles: Vec<String> = Vec::new();
    for p in only {
        if !profiles.contains(p) {
            profiles.push(p.clone());
        }
    }
    profiles
}

/// Scans `profiles` and their regions at the same time. Each profile also
/// scans `extra_regions`. The region lookup and each region's list get their
/// own timeout, so a slow region doesn't lose the others. Reports come back in
/// profile order, then region order.
pub async fn scan(
    source: &dyn EnvironmentSource,
    profiles: &[String],
    extra_regions: &[String],
) -> (Vec<ProfileReport>, Vec<Found>) {
    let jobs = profiles
        .iter()
        .map(|p| scan_profile(source, p, extra_regions));
    let per_profile = futures_util::future::join_all(jobs).await;
    let mut reports = Vec::new();
    let mut found = Vec::new();
    for (r, f) in per_profile {
        reports.extend(r);
        found.extend(f);
    }
    (reports, found)
}

async fn scan_profile(
    source: &dyn EnvironmentSource,
    profile: &str,
    extra_regions: &[String],
) -> (Vec<ProfileReport>, Vec<Found>) {
    let mut reports = Vec::new();
    let own = match tokio::time::timeout(PROFILE_TIMEOUT, source.region_of(profile)).await {
        Ok(region) => region,
        Err(_) => {
            reports.push(report(profile, None, Err(ScanFailure::Timeout), 0));
            None
        }
    };
    let mut regions: Vec<String> = Vec::new();
    for r in own.into_iter().chain(extra_regions.iter().cloned()) {
        if !regions.contains(&r) {
            regions.push(r);
        }
    }
    if regions.is_empty() && reports.is_empty() {
        reports.push(report(profile, None, Err(ScanFailure::NoRegion), 0));
    }
    let jobs = regions.into_iter().map(|region| async move {
        let listed = tokio::time::timeout(PROFILE_TIMEOUT, source.list(profile, &region)).await;
        (region, listed.unwrap_or(Err(ScanFailure::Timeout)))
    });
    let mut found = Vec::new();
    for (region, listed) in futures_util::future::join_all(jobs).await {
        match listed {
            Ok(listing) => {
                let arns = listing.found.iter().map(|e| e.arn.clone()).collect();
                reports.push(report(profile, Some(region), Ok(arns), listing.skipped));
                found.extend(listing.found);
            }
            Err(e) => reports.push(report(profile, Some(region), Err(e), 0)),
        }
    }
    (reports, found)
}

fn report(
    profile: &str,
    region: Option<String>,
    outcome: Result<Vec<String>, ScanFailure>,
    skipped: usize,
) -> ProfileReport {
    ProfileReport {
        profile: profile.to_string(),
        region,
        outcome,
        skipped,
    }
}

pub struct Options {
    pub profiles: Vec<String>,
    pub regions: Vec<String>,
    pub print: bool,
}

/// The fake source named by `AIRFLOW_TUI_FAKE_DISCOVERY`, otherwise AWS.
pub fn source_from_env() -> anyhow::Result<Box<dyn EnvironmentSource>> {
    source_for(std::env::var("AIRFLOW_TUI_FAKE_DISCOVERY").ok())
}

/// A build without the `e2e` feature has no fake, so naming one is an error rather than a
/// silent call to real AWS.
fn source_for(fake: Option<String>) -> anyhow::Result<Box<dyn EnvironmentSource>> {
    let Some(file) = fake else {
        return Ok(Box::new(crate::airflow::discover::AwsEnvironmentSource));
    };
    #[cfg(feature = "e2e")]
    {
        let text = std::fs::read_to_string(&file)
            .with_context(|| format!("Can't read AIRFLOW_TUI_FAKE_DISCOVERY {file}"))?;
        let fake = crate::airflow::discover::FakeEnvironmentSource::from_json(&text)
            .with_context(|| format!("Bad AIRFLOW_TUI_FAKE_DISCOVERY {file}"))?;
        Ok(Box::new(fake))
    }
    #[cfg(not(feature = "e2e"))]
    anyhow::bail!(
        "AIRFLOW_TUI_FAKE_DISCOVERY is set to {file}, but this build has no fake. Build with --features e2e."
    )
}

/// Finds MWAA environments, asks which to add, and adds them to the config file.
/// Returns how many entries it wrote.
pub fn run(
    config_path: &Path,
    opts: &Options,
    source: &dyn EnvironmentSource,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> anyhow::Result<usize> {
    let aws_profile = std::env::var("AWS_PROFILE").ok();
    let timezone = iana_time_zone::get_timezone()
        .ok()
        .filter(|name| name.parse::<chrono_tz::Tz>().is_ok());
    run_with(
        config_path,
        opts,
        source,
        aws_profile.as_deref(),
        timezone.as_deref(),
        input,
        out,
    )
}

fn run_with(
    config_path: &Path,
    opts: &Options,
    source: &dyn EnvironmentSource,
    aws_profile_env: Option<&str>,
    timezone: Option<&str>,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> anyhow::Result<usize> {
    let path = config_path.display();
    let old_text = match std::fs::read_to_string(config_path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).with_context(|| format!("Couldn't read {path}")),
    };
    let existing = existing_from_yaml(old_text.as_deref().unwrap_or(""))
        .map_err(|e| anyhow::anyhow!("Fix {path} first. It isn't valid YAML: {e:#}"))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let profiles = runtime.block_on(profiles_to_scan(source, &opts.profiles));
    write!(out, "{}", render_header(profiles.len()))?;
    out.flush()?;
    let (reports, found) = runtime.block_on(scan(source, &profiles, &opts.regions));
    let cands = candidates(found, &profiles, aws_profile_env, &existing);
    write!(out, "{}", render_report(&reports))?;
    if !cands.is_empty() {
        writeln!(out)?;
        write!(out, "{}", render_list(&cands))?;
    }
    let offered: Vec<&Candidate> = cands
        .iter()
        .filter(|c| matches!(c.offer, Offer::Yes { .. }))
        .collect();
    if offered.is_empty() {
        writeln!(out, "No new environments found.")?;
        return Ok(0);
    }
    if opts.print {
        for c in &offered {
            writeln!(out, "  # {}", c.arn)?;
            write!(out, "{}", entry_yaml(c, 2, "\n"))?;
        }
        return Ok(0);
    }
    let chosen: Vec<&Candidate> = loop {
        write!(out, "{}", prompt(offered.len(), config_path))?;
        out.flush()?;
        let mut line = String::new();
        if input.read_line(&mut line)? == 0 {
            return Ok(0);
        }
        match parse_selection(&line, offered.len()) {
            Ok(Selection::All) => break offered.clone(),
            Ok(Selection::None) => return Ok(0),
            Ok(Selection::These(picks)) => break picks.into_iter().map(|i| offered[i]).collect(),
            Err(message) => writeln!(out, "{message}")?,
        }
    };
    let new_text = match &old_text {
        Some(old) => insert_instances(old, &chosen),
        None => Some(new_config_text(&chosen, timezone)),
    }
    .filter(|new| check_insertion(old_text.as_deref().unwrap_or(""), new, &chosen));
    let Some(new_text) = new_text else {
        writeln!(
            out,
            "Couldn't add to {path} safely. Add these lines under instances: yourself:"
        )?;
        for c in &chosen {
            write!(out, "{}", entry_yaml(c, 2, "\n"))?;
        }
        return Ok(0);
    };
    if old_text.is_some() {
        files::backup(config_path)?;
    }
    files::replace(config_path, &new_text)?;
    let n = chosen.len();
    if old_text.is_none() {
        writeln!(out, "\nYour new config:\n\n{new_text}")?;
        writeln!(out, "{}", edit_note(config_path))?;
        return Ok(n);
    }
    let noun = if n == 1 {
        "environment"
    } else {
        "environments"
    };
    let entries: String = chosen.iter().map(|c| entry_yaml(c, 2, "\n")).collect();
    writeln!(out, "\nAdded {n} {noun}:\n\n{entries}")?;
    writeln!(out, "{}", edit_note(config_path))?;
    if !new_text.lines().any(|l| l.starts_with("logins:")) {
        writeln!(out, "{LOGIN_HINT}")?;
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::discover::FakeEnvironmentSource;
    use crate::logic::discover::ScanFailure;

    fn env(name: &str, region: &str) -> String {
        format!(
            r#"{{"arn":"arn:aws:airflow:{region}:1:environment/{name}","name":"{name}","airflow_version":"2.10.3","status":"AVAILABLE"}}"#
        )
    }

    fn fake(json: &str) -> FakeEnvironmentSource {
        FakeEnvironmentSource::from_json(json).unwrap()
    }

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    async fn scan_every(
        src: &dyn EnvironmentSource,
        extra_regions: &[String],
    ) -> (Vec<ProfileReport>, Vec<Found>) {
        let profiles = profiles_to_scan(src, &[]).await;
        scan(src, &profiles, extra_regions).await
    }

    #[test]
    fn no_fake_named_means_aws() {
        assert!(source_for(None).is_ok());
    }

    #[cfg(not(feature = "e2e"))]
    #[test]
    fn a_fake_named_in_a_build_without_fakes_is_refused() {
        let err = source_for(Some("fake.json".into())).err().unwrap();
        assert!(format!("{err:#}").contains("--features e2e"), "{err:#}");
    }

    #[cfg(feature = "e2e")]
    #[test]
    fn a_fake_named_in_an_e2e_build_is_read() {
        let path = temp_config("fake", None).with_file_name("fake.json");
        std::fs::write(&path, r#"{"profiles":["x"]}"#).unwrap();
        let src = source_for(Some(path.to_string_lossy().into_owned())).unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert_eq!(rt.block_on(src.profiles()), ["x"]);
        assert!(source_for(Some("/nonexistent/fake.json".into())).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn scan_reports_each_profile_in_order() {
        let src = fake(&format!(
            r#"{{"profiles":["b","a"],"regions":{{"a":"us-east-1","b":"eu-west-1"}},
            "results":{{"a/us-east-1":[{}],"b/eu-west-1":"expired"}}}}"#,
            env("prod", "us-east-1")
        ));
        let (reports, found) = scan_every(&src, &[]).await;
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].profile, "b");
        assert_eq!(reports[0].region.as_deref(), Some("eu-west-1"));
        assert_eq!(reports[0].outcome, Err(ScanFailure::Expired));
        assert_eq!(reports[1].profile, "a");
        assert_eq!(
            reports[1].outcome,
            Ok(vec![
                "arn:aws:airflow:us-east-1:1:environment/prod".to_string()
            ])
        );
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].profile, "a");
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_profile_times_out_without_blocking_others() {
        let src = fake(&format!(
            r#"{{"profiles":["slow1","slow2","ok"],
            "regions":{{"slow1":"us-east-1","slow2":"us-east-1","ok":"us-east-1"}},
            "results":{{"ok/us-east-1":[{}]}},"hang":["slow1","slow2"]}}"#,
            env("prod", "us-east-1")
        ));
        let start = tokio::time::Instant::now();
        let (reports, found) = scan_every(&src, &[]).await;
        assert_eq!(start.elapsed(), PROFILE_TIMEOUT);
        assert_eq!(reports[0].profile, "slow1");
        assert_eq!(reports[0].outcome, Err(ScanFailure::Timeout));
        assert_eq!(reports[1].profile, "slow2");
        assert_eq!(reports[1].outcome, Err(ScanFailure::Timeout));
        assert_eq!(reports[2].profile, "ok");
        assert!(reports[2].outcome.is_ok());
        assert_eq!(found.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_environment_that_cannot_be_read_is_skipped_alone() {
        let denied = env("secret", "us-east-1").replace('}', r#","get":"denied"}"#);
        let src = fake(&format!(
            r#"{{"profiles":["a"],"regions":{{"a":"us-east-1"}},
            "results":{{"a/us-east-1":[{},{denied}]}}}}"#,
            env("prod", "us-east-1")
        ));
        let (reports, found) = scan_every(&src, &[]).await;
        assert_eq!(reports.len(), 1);
        assert_eq!(
            reports[0].outcome,
            Ok(vec![
                "arn:aws:airflow:us-east-1:1:environment/prod".to_string()
            ])
        );
        assert_eq!(reports[0].skipped, 1);
        assert_eq!(found.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_region_keeps_the_regions_that_answered() {
        let src = fake(&format!(
            r#"{{"profiles":["sandbox"],"regions":{{"sandbox":"us-east-1"}},
            "results":{{"sandbox/us-east-1":[{}]}},"hang":["sandbox/us-west-2"]}}"#,
            env("prod", "us-east-1")
        ));
        let start = tokio::time::Instant::now();
        let (reports, found) = scan_every(&src, &names(&["us-west-2"])).await;
        assert_eq!(start.elapsed(), PROFILE_TIMEOUT);
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].region.as_deref(), Some("us-east-1"));
        assert_eq!(
            reports[0].outcome,
            Ok(vec![
                "arn:aws:airflow:us-east-1:1:environment/prod".to_string()
            ])
        );
        assert_eq!(reports[1].region.as_deref(), Some("us-west-2"));
        assert_eq!(reports[1].outcome, Err(ScanFailure::Timeout));
        assert_eq!(found.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn no_region_and_no_extra_regions_is_no_region() {
        let src = fake(r#"{"profiles":["a"]}"#);
        let (reports, found) = scan_every(&src, &[]).await;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].region, None);
        assert_eq!(reports[0].outcome, Err(ScanFailure::NoRegion));
        assert!(found.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn extra_regions_scan_every_profile() {
        let src = fake(&format!(
            r#"{{"profiles":["a","b"],"regions":{{"a":"us-east-1"}},
            "results":{{"a/eu-west-1":[{}],"b/eu-west-1":[]}}}}"#,
            env("eu", "eu-west-1")
        ));
        let extra = names(&["eu-west-1", "us-east-1"]);
        let (reports, found) = scan_every(&src, &extra).await;
        let seen: Vec<(&str, Option<&str>)> = reports
            .iter()
            .map(|r| (r.profile.as_str(), r.region.as_deref()))
            .collect();
        assert_eq!(
            seen,
            vec![
                ("a", Some("us-east-1")),
                ("a", Some("eu-west-1")),
                ("b", Some("eu-west-1")),
                ("b", Some("us-east-1")),
            ]
        );
        assert_eq!(found.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn only_limits_profiles() {
        let src = fake(r#"{"profiles":["a","b","c"],"regions":{"a":"r","b":"r","c":"r"}}"#);
        let only = profiles_to_scan(&src, &names(&["c", "a", "unlisted", "a"])).await;
        assert_eq!(only, ["c", "a", "unlisted"]);
        let (reports, _) = scan(&src, &only, &[]).await;
        let order: Vec<&str> = reports.iter().map(|r| r.profile.as_str()).collect();
        assert_eq!(order, vec!["c", "a", "unlisted"]);
        assert_eq!(reports[2].outcome, Err(ScanFailure::NoRegion));
    }

    #[tokio::test(start_paused = true)]
    async fn scan_with_no_profiles_uses_the_default_chain() {
        let src = fake(r#"{"regions":{"default":"us-east-1"}}"#);
        let (reports, _) = scan_every(&src, &[]).await;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].profile, "default");
        assert_eq!(reports[0].outcome, Ok(vec![]));
    }

    const OLD_CONFIG: &str = "# my config\ninstances:\n  - name: local\n    kind: airflow\n    url: http://localhost:8080\n    username: u\n    password: p\n";

    fn two_envs() -> FakeEnvironmentSource {
        fake(&format!(
            r#"{{"profiles":["dev"],"regions":{{"dev":"us-east-1"}},
            "results":{{"dev/us-east-1":[{},{}]}}}}"#,
            env("alpha", "us-east-1"),
            env("beta", "us-east-1")
        ))
    }

    fn temp_config(name: &str, contents: Option<&str>) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "airflow-tui-discover-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.yaml");
        if let Some(text) = contents {
            std::fs::write(&path, text).unwrap();
        }
        path
    }

    fn go(
        path: &Path,
        print: bool,
        source: &dyn EnvironmentSource,
        input: &str,
    ) -> (anyhow::Result<usize>, String) {
        let opts = Options {
            profiles: vec![],
            regions: vec![],
            print,
        };
        let mut out = Vec::new();
        let result = run_with(
            path,
            &opts,
            source,
            None,
            None,
            &mut std::io::Cursor::new(input.as_bytes().to_vec()),
            &mut out,
        );
        (result, String::from_utf8(out).unwrap())
    }

    fn chosen_of(source: &FakeEnvironmentSource) -> Vec<crate::logic::discover::Candidate> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (reports, found) = rt.block_on(scan_every(source, &[]));
        let order: Vec<String> = reports.iter().map(|r| r.profile.clone()).collect();
        crate::logic::discover::candidates(
            found,
            &order,
            None,
            &existing_from_yaml(OLD_CONFIG).unwrap(),
        )
    }

    #[test]
    fn adds_all_on_enter_and_keeps_a_backup() {
        let path = temp_config("all", Some(OLD_CONFIG));
        let src = two_envs();
        let (result, out) = go(&path, false, &src, "\n");
        assert_eq!(result.unwrap(), 2);
        let cands = chosen_of(&src);
        let refs: Vec<_> = cands.iter().collect();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            insert_instances(OLD_CONFIG, &refs).unwrap()
        );
        let bak = path.with_file_name("config.yaml.bak");
        assert_eq!(std::fs::read_to_string(bak).unwrap(), OLD_CONFIG);
        let entries: String = refs.iter().map(|c| entry_yaml(c, 2, "\n")).collect();
        assert!(
            out.ends_with(&format!(
                "Added 2 environments:\n\n{entries}\n{}\n{LOGIN_HINT}\n",
                edit_note(&path)
            )),
            "{out}"
        );
    }

    #[test]
    fn adds_only_the_picked_ones() {
        let path = temp_config("one", Some(OLD_CONFIG));
        let (result, out) = go(&path, false, &two_envs(), "1\n");
        assert_eq!(result.unwrap(), 1);
        assert!(out.contains("Added 1 environment:\n"));
    }

    #[test]
    fn the_picked_number_writes_that_entry_when_an_unoffered_row_sorts_first() {
        let old = format!(
            "{OLD_CONFIG}  - name: alpha\n    kind: mwaa\n    environment: alpha\n    region: us-east-1\n"
        );
        let path = temp_config("pick", Some(&old));
        let (result, out) = go(&path, false, &two_envs(), "1\n");
        assert_eq!(result.unwrap(), 1);
        let alpha_row = out.lines().position(|l| l.contains("already in config"));
        let beta_row = out.lines().position(|l| l.starts_with("1  beta"));
        assert!(alpha_row < beta_row, "{out}");
        let new = std::fs::read_to_string(&path).unwrap();
        let added = new.strip_prefix(old.as_str()).expect("old text kept");
        assert_eq!(
            added,
            "  - name: beta\n    kind: mwaa\n    environment: beta\n    region: us-east-1\n    aws_profile: dev\n"
        );
    }

    #[test]
    fn n_writes_nothing() {
        let path = temp_config("n", Some(OLD_CONFIG));
        let (result, _) = go(&path, false, &two_envs(), "n\n");
        assert_eq!(result.unwrap(), 0);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), OLD_CONFIG);
        assert!(!path.with_file_name("config.yaml.bak").exists());
    }

    #[test]
    fn end_of_input_writes_nothing() {
        let path = temp_config("eof", Some(OLD_CONFIG));
        let (result, _) = go(&path, false, &two_envs(), "");
        assert_eq!(result.unwrap(), 0);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), OLD_CONFIG);
        assert!(!path.with_file_name("config.yaml.bak").exists());
    }

    #[test]
    fn garbage_asks_again() {
        let path = temp_config("garbage", Some(OLD_CONFIG));
        let (result, out) = go(&path, false, &two_envs(), "x\n1\n");
        assert_eq!(result.unwrap(), 1);
        let retry = "Type numbers from the list, like 1,3, or n for none.\n";
        assert_eq!(out.matches(retry).count(), 1);
    }

    #[test]
    fn print_writes_nothing_and_shows_yaml_and_arns() {
        let path = temp_config("print", Some(OLD_CONFIG));
        let src = two_envs();
        let (result, out) = go(&path, true, &src, "");
        assert_eq!(result.unwrap(), 0);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), OLD_CONFIG);
        for c in chosen_of(&src) {
            assert!(out.contains(&format!("  # {}\n{}", c.arn, entry_yaml(&c, 2, "\n"))));
        }
        assert!(!out.contains("Enter for all"));
    }

    #[test]
    fn no_file_creates_one() {
        let path = temp_config("nofile", None);
        let path = path.parent().unwrap().join("missing").join("config.yaml");
        let src = two_envs();
        let (result, out) = go(&path, false, &src, "\n");
        assert_eq!(result.unwrap(), 2);
        let cands = chosen_of(&src);
        let refs: Vec<_> = cands.iter().collect();
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text, new_config_text(&refs, None));
        assert!(
            out.ends_with(&format!(
                "Your new config:\n\n{text}\n{}\n",
                edit_note(&path)
            )),
            "{out}"
        );
    }

    #[test]
    fn unsafe_insert_prints_instead() {
        let old =
            "instances: [{name: a, kind: airflow, url: http://a, username: u, password: p}]\n";
        let path = temp_config("unsafe", Some(old));
        let src = two_envs();
        let (result, out) = go(&path, false, &src, "\n");
        assert_eq!(result.unwrap(), 0);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), old);
        assert!(out.contains(&format!(
            "Couldn't add to {} safely. Add these lines under instances: yourself:\n",
            path.display()
        )));
        for c in chosen_of(&src) {
            assert!(out.contains(&entry_yaml(&c, 2, "\n")));
        }
    }

    #[test]
    fn mentions_logins_when_the_file_has_none() {
        let path = temp_config("logins", Some(OLD_CONFIG));
        let (_, out) = go(&path, false, &two_envs(), "\n");
        assert!(out.contains(&format!("{LOGIN_HINT}\n")));
    }

    #[test]
    fn stays_quiet_about_logins_when_the_file_has_them() {
        let old = format!("logins:\n  w:\n    command: x\n{OLD_CONFIG}");
        let path = temp_config("haslogins", Some(&old));
        let (result, out) = go(&path, false, &two_envs(), "\n");
        assert_eq!(result.unwrap(), 2);
        assert!(!out.contains("To log in from the app"));
    }

    #[test]
    fn all_profiles_failing_writes_nothing() {
        let path = temp_config("failing", Some(OLD_CONFIG));
        let src = fake(
            r#"{"profiles":["dev"],"regions":{"dev":"us-east-1"},"results":{"dev/us-east-1":"expired"}}"#,
        );
        let (result, out) = go(&path, false, &src, "\n");
        assert_eq!(result.unwrap(), 0);
        assert!(out.contains("dev"));
        assert!(out.ends_with("No new environments found.\n"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), OLD_CONFIG);
    }

    /// Output shared between the writer `run_with` gets and the source, so
    /// the source can see what was printed before the scan reached it.
    #[derive(Clone, Default)]
    struct Shared(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl Shared {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl Write for Shared {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Records the output so far each time a region is listed.
    struct Watched {
        inner: FakeEnvironmentSource,
        out: Shared,
        seen: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl EnvironmentSource for Watched {
        async fn profiles(&self) -> Vec<String> {
            self.inner.profiles().await
        }
        async fn region_of(&self, profile: &str) -> Option<String> {
            self.inner.region_of(profile).await
        }
        async fn list(
            &self,
            profile: &str,
            region: &str,
        ) -> Result<crate::logic::discover::Listing, ScanFailure> {
            self.seen.lock().unwrap().push(self.out.text());
            self.inner.list(profile, region).await
        }
    }

    #[test]
    fn header_counts_profiles_and_comes_before_the_scan() {
        let path = temp_config("header", Some(OLD_CONFIG));
        let out = Shared::default();
        let src = Watched {
            inner: fake(r#"{"profiles":["a","b"],"regions":{"a":"us-east-1","b":"us-east-1"}}"#),
            out: out.clone(),
            seen: Default::default(),
        };
        let opts = Options {
            profiles: vec![],
            regions: names(&["eu-west-1", "ap-south-1"]),
            print: false,
        };
        let header = "Looking for MWAA environments in 2 profiles…\n";
        run_with(
            &path,
            &opts,
            &src,
            None,
            None,
            &mut std::io::Cursor::new(Vec::new()),
            &mut out.clone(),
        )
        .unwrap();
        let seen = src.seen.lock().unwrap();
        assert_eq!(seen.len(), 6);
        assert!(seen.iter().all(|s| s == header), "{seen:?}");
        assert!(out.text().starts_with(header), "{}", out.text());
        assert_eq!(out.text().matches("Looking for").count(), 1);
    }

    #[test]
    fn unreadable_existing_config_stops() {
        let path = temp_config("badyaml", Some("instances: [\n"));
        let (result, _) = go(&path, false, &two_envs(), "\n");
        let err = format!("{:#}", result.unwrap_err());
        assert!(err.contains(&format!("Fix {} first", path.display())));
    }
}
