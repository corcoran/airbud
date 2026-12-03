#[test]
fn version_names_the_commit_and_build_date() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_airbud"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    let pattern = format!(
        r"^airbud {} \(([0-9a-f]{{7}}|unknown)\) - \d{{4}}-\d{{2}}-\d{{2}}\n$",
        regex::escape(env!("CARGO_PKG_VERSION"))
    );
    assert!(
        regex::Regex::new(&pattern).unwrap().is_match(&text),
        "{text:?}"
    );
}

#[test]
fn discover_help_says_how_to_pick_profiles() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_airbud"))
        .args(["discover", "--help"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(
        text.contains("Scan only this AWS profile (repeat for more). Default: every profile"),
        "{text}"
    );
}
