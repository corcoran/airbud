use std::path::Path;
use std::process::Command;

/// Runs git with `args` and returns its trimmed stdout, or None when git fails
/// or prints nothing.
fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (!text.is_empty()).then_some(text)
}

fn main() {
    let git_hash = git(&["rev-parse", "--short=7", "HEAD"])
        .or_else(|| {
            std::env::var("GITHUB_SHA")
                .ok()
                .filter(|sha| sha.len() >= 7)
                .map(|sha| sha[..7].to_string())
        })
        .unwrap_or_else(|| "unknown".to_string());
    let build_date = jiff::Timestamp::now().strftime("%Y-%m-%d").to_string();
    println!("cargo:rustc-env=GIT_HASH={git_hash}");
    println!("cargo:rustc-env=BUILD_DATE={build_date}");

    println!("cargo:rerun-if-env-changed=GITHUB_SHA");
    // In a worktree `.git` is a file, so ask git where HEAD and the refs live.
    let mut watched = vec!["HEAD".to_string(), "packed-refs".to_string()];
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watched.push(branch);
    }
    for name in watched {
        if let Some(path) = git(&["rev-parse", "--git-path", &name])
            && Path::new(&path).exists()
        {
            println!("cargo:rerun-if-changed={path}");
        }
    }
}
