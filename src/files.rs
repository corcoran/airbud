//! Safe whole-file writes shared by the config and tags files.

use std::path::Path;

use anyhow::Context;

/// Replaces the whole file, making its folder first.
/// The new text goes to a temp file next to it and is renamed over it, so a
/// crash leaves the old file or the new one, never half of one. A symlink is
/// followed, so the file it points to is the one replaced, and the file's
/// permissions are kept.
pub fn replace(path: &Path, contents: &str) -> anyhow::Result<()> {
    use std::io::Write;
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let path = resolved.as_path();
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(dir).with_context(|| format!("Couldn't create {}", dir.display()))?;
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let temp = dir.join(format!(".{file_name}.{}.tmp", std::process::id()));
    let written = create_temp(&temp, temp_mode(path)).and_then(|mut file| {
        file.write_all(contents.as_bytes())?;
        if let Ok(old) = std::fs::metadata(path) {
            file.set_permissions(old.permissions())?;
        }
        file.sync_all()
    });
    let result = written.and_then(|()| std::fs::rename(&temp, path));
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result.with_context(|| format!("Couldn't write {}", path.display()))
}

/// The mode the temp file is created with: the file's own when it exists, else the usual 0o666
/// (the umask still applies). Created any looser, a private file would be readable for a moment.
fn temp_mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).map_or(0o666, |m| m.permissions().mode() & 0o7777)
}

/// A new, empty file with `mode`. A leftover file of the same name is removed first, since
/// opening an existing file wouldn't change its mode.
fn create_temp(temp: &Path, mode: u32) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    match std::fs::remove_file(temp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(temp)
}

/// Copies the file to the same name plus `.bak` beside it. A symlink is followed, so the copy
/// sits next to the file it points to.
/// Writes `text` to a new file in `dir` that only the owner can read, and keeps it.
pub fn write_private(
    dir: &Path,
    prefix: &str,
    suffix: &str,
    text: &str,
) -> std::io::Result<std::path::PathBuf> {
    use std::io::Write;
    std::fs::create_dir_all(dir)?;
    let mut file = tempfile::Builder::new()
        .prefix(prefix)
        .suffix(suffix)
        .tempfile_in(dir)?;
    file.write_all(text.as_bytes())?;
    let (_, path) = file.keep().map_err(|e| e.error)?;
    Ok(path)
}

/// Deletes the regular files in `dir` whose names start with `prefix` and end with `suffix`.
/// `dir` may be any folder `--cache-dir` names, so symlinks and folders are left alone. A
/// missing folder or a file that won't go is skipped.
pub fn remove_stale(dir: &Path, prefix: &str, suffix: &str) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let path = entry.path();
        let plain = std::fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_file());
        if plain && name.starts_with(prefix) && name.ends_with(suffix) {
            let _ = std::fs::remove_file(&path);
        }
    }
}

pub fn backup(path: &Path) -> anyhow::Result<()> {
    let resolved =
        std::fs::canonicalize(path).with_context(|| format!("Couldn't find {}", path.display()))?;
    let mut name = resolved.file_name().unwrap_or_default().to_os_string();
    name.push(".bak");
    let copy = resolved.with_file_name(name);
    std::fs::copy(&resolved, &copy)
        .with_context(|| format!("Couldn't copy {} to {}", resolved.display(), copy.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn temp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("airbud-files-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn replace_writes_whole_file_and_leaves_no_temp_file() {
        let dir = temp("replace");
        let path = dir.join("nested").join("config.yaml");
        replace(&path, "one\ntwo\n").unwrap();
        replace(&path, "three\n").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "three\n");
        assert_eq!(names(&dir.join("nested")), ["config.yaml"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn the_temp_file_starts_with_the_old_files_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp("mode");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.yaml");
        assert_eq!(temp_mode(&path), 0o666);
        std::fs::write(&path, "password: x\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(temp_mode(&path), 0o600);
        // Created with that mode before anything is written to it.
        let tmp = dir.join(".config.yaml.tmp");
        std::fs::write(&tmp, "stale").unwrap();
        drop(create_temp(&tmp, 0o600).unwrap());
        assert_eq!(mode_of(&tmp), 0o600);
        assert_eq!(std::fs::read_to_string(&tmp).unwrap(), "");
        replace(&path, "password: y\n").unwrap();
        assert_eq!(mode_of(&path), 0o600);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn replace_follows_a_symlink() {
        let dir = temp("symlink");
        let repo = dir.join("dotfiles");
        std::fs::create_dir_all(&repo).unwrap();
        let target = repo.join("config.yaml");
        std::fs::write(&target, "old\n").unwrap();
        let link = dir.join("config.yaml");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        replace(&link, "new\n").unwrap();
        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "new\n");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn remove_stale_deletes_only_plain_files_with_the_prefix_and_suffix() {
        let dir = temp("stale");
        let outside = temp("stale-outside");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        for name in [
            "value-abc.txt",
            "value-proposition.docx",
            "value-",
            "conf-abc.json",
            "cache.db",
        ] {
            std::fs::write(dir.join(name), "x").unwrap();
        }
        std::fs::create_dir(dir.join("value-x.txt")).unwrap();
        let target = outside.join("notes.txt");
        std::fs::write(&target, "mine").unwrap();
        std::os::unix::fs::symlink(&target, dir.join("value-y.txt")).unwrap();

        remove_stale(&dir, "value-", ".txt");
        assert_eq!(
            names(&dir),
            [
                "cache.db",
                "conf-abc.json",
                "value-",
                "value-proposition.docx",
                "value-x.txt",
                "value-y.txt",
            ]
        );
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "mine");
        remove_stale(&dir.join("missing"), "value-", ".txt");
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::remove_dir_all(&outside).unwrap();
    }

    #[test]
    fn backup_copies_next_to_the_resolved_file() {
        let dir = temp("backup");
        let repo = dir.join("dotfiles");
        std::fs::create_dir_all(&repo).unwrap();
        let target = repo.join("config.yaml");
        std::fs::write(&target, "keep me\n").unwrap();
        let link = dir.join("config.yaml");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        backup(&link).unwrap();
        assert_eq!(
            std::fs::read_to_string(repo.join("config.yaml.bak")).unwrap(),
            "keep me\n"
        );
        assert_eq!(names(&dir), ["config.yaml", "dotfiles"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
