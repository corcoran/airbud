use std::path::{Path, PathBuf};

use anyhow::Context;

use crate::logic::tags::{LocalTags, parse_local_tags, render_local_tags};

/// `tags.yaml` next to the config file.
pub fn default_path(config_path: &Path) -> PathBuf {
    config_path.with_file_name("tags.yaml")
}

/// A missing file is no tags.
pub fn load(path: &Path) -> anyhow::Result<LocalTags> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(LocalTags::default()),
        Err(err) => return Err(err).with_context(|| format!("Couldn't read {}", path.display())),
    };
    let value: serde_json::Value = serde_saphyr::from_str(&text)
        .with_context(|| format!("{} isn't valid YAML", path.display()))?;
    parse_local_tags(&value).with_context(|| format!("Problem in {}", path.display()))
}

/// Writes the whole file, making its folder first. Hand-written comments are lost.
/// The new text goes to a temp file next to it and is renamed over it, so a
/// crash leaves the old file or the new one, never half of one. A symlink is
/// followed, so the file it points to is the one replaced, and the file's
/// permissions are kept.
pub fn save(path: &Path, tags: &LocalTags) -> anyhow::Result<()> {
    use std::io::Write;
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let path = resolved.as_path();
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    std::fs::create_dir_all(dir).with_context(|| format!("Couldn't create {}", dir.display()))?;
    let temp = dir.join(format!(".tags.yaml.{}.tmp", std::process::id()));
    let written = std::fs::File::create(&temp).and_then(|mut file| {
        file.write_all(render_local_tags(tags).as_bytes())?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn temp(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("airflow-tui-tags-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn missing_file_is_empty_and_save_then_load_round_trips() {
        let dir = temp("roundtrip");
        let path = dir.join("nested").join("tags.yaml");
        assert_eq!(load(&path).unwrap(), LocalTags::default());
        let mut tags = LocalTags::default();
        tags.set_exact("a", vec!["mine".into()]);
        save(&path, &tags).unwrap();
        assert_eq!(load(&path).unwrap(), tags);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn save_replaces_the_file_whole_and_leaves_no_temp_file() {
        let dir = temp("atomic");
        let path = dir.join("tags.yaml");
        let mut tags = LocalTags::default();
        tags.set_exact("a", vec!["one".into()]);
        save(&path, &tags).unwrap();
        tags.set_exact("a", vec!["two".into()]);
        save(&path, &tags).unwrap();
        assert_eq!(load(&path).unwrap(), tags);
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["tags.yaml"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_failed_save_keeps_the_old_file_and_leaves_no_temp_file() {
        let dir = temp("atomic-fail");
        // A folder where the file should be lets the temp file be written
        // and makes the rename fail.
        let path = dir.join("tags.yaml");
        std::fs::create_dir_all(path.join("keep")).unwrap();
        assert!(save(&path, &LocalTags::default()).is_err());
        assert!(path.join("keep").is_dir());
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["tags.yaml"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn saving_through_a_symlink_keeps_the_link() {
        let dir = temp("symlink");
        let repo = dir.join("dotfiles");
        std::fs::create_dir_all(&repo).unwrap();
        let target = repo.join("tags.yaml");
        std::fs::write(&target, "all:\n  a: [old]\n").unwrap();
        let link = dir.join("tags.yaml");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let mut tags = LocalTags::default();
        tags.set_exact("a", vec!["new".into()]);
        save(&link, &tags).unwrap();
        assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
        assert_eq!(load(&target).unwrap(), tags);
        assert_eq!(std::fs::read_dir(&repo).unwrap().count(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn saving_keeps_the_files_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp("mode");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tags.yaml");
        std::fs::write(&path, "all: {}\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        save(&path, &LocalTags::default()).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn bad_files_name_the_path() {
        let dir = temp("bad");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tags.yaml");
        std::fs::write(&path, "- just\n- a list\n").unwrap();
        let err = format!("{:#}", load(&path).unwrap_err());
        assert!(err.contains("tags.yaml"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn default_path_is_next_to_the_config() {
        assert_eq!(
            default_path(Path::new("/x/airflow-tui/config.yaml")),
            Path::new("/x/airflow-tui/tags.yaml")
        );
    }
}
