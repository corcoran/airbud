//! Mapping file paths from Airflow's machine to the user's checkout.

use std::path::PathBuf;

use crate::config::SourceConfig;

#[derive(Debug, Clone, Default)]
pub struct SourceMap {
    /// Remote prefix and the local folder it maps to.
    prefixes: Vec<(String, PathBuf)>,
}

impl SourceMap {
    pub fn new(source: &SourceConfig, remote_dags: &str) -> SourceMap {
        let mut prefixes = vec![(trim_slash(remote_dags), source.dags.clone())];
        prefixes.extend(
            source
                .paths
                .iter()
                .map(|(remote, local)| (trim_slash(remote), local.clone())),
        );
        SourceMap { prefixes }
    }

    /// The local path for a remote one: the longest matching prefix wins.
    pub fn to_local(&self, remote: &str) -> Option<PathBuf> {
        let (prefix, local) = self
            .prefixes
            .iter()
            .filter(|(prefix, _)| {
                remote == prefix
                    || remote
                        .strip_prefix(prefix.as_str())
                        .is_some_and(|rest| rest.starts_with('/'))
            })
            .max_by_key(|(prefix, _)| prefix.len())?;
        let rest = remote[prefix.len()..].trim_start_matches('/');
        if rest.split('/').any(|part| part == "..") {
            return None;
        }
        Some(if rest.is_empty() {
            local.clone()
        } else {
            local.join(rest)
        })
    }
}

/// `path` relative to the deployed dags folder, or `None` outside it.
pub fn relative(path: &str, root: Option<&str>) -> Option<String> {
    let rest = path.strip_prefix(root?.trim_end_matches('/'))?;
    rest.strip_prefix('/').map(str::to_string)
}

/// The deepest folder that holds every file, for when the config does not say.
pub fn infer_remote_dags(filelocs: &[String]) -> Option<String> {
    let mut common: Option<Vec<&str>> = None;
    for fileloc in filelocs {
        let mut parts: Vec<&str> = fileloc.split('/').collect();
        parts.pop();
        common = Some(match common {
            None => parts,
            Some(prev) => prev
                .iter()
                .zip(&parts)
                .take_while(|(a, b)| a == b)
                .map(|(a, _)| *a)
                .collect(),
        });
    }
    let folder = common?.join("/");
    (!folder.is_empty()).then_some(folder)
}

fn trim_slash(path: &str) -> String {
    path.trim_end_matches('/').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(paths: &[(&str, &str)]) -> SourceConfig {
        SourceConfig {
            dags: PathBuf::from("/home/me/dags"),
            remote_dags: None,
            paths: paths
                .iter()
                .map(|(r, l)| (r.to_string(), PathBuf::from(l)))
                .collect(),
        }
    }

    #[test]
    fn maps_remote_path_to_local() {
        let map = SourceMap::new(&source(&[]), "/usr/local/airflow/dags");
        assert_eq!(
            map.to_local("/usr/local/airflow/dags/lib/x.py"),
            Some(PathBuf::from("/home/me/dags/lib/x.py"))
        );
        assert_eq!(map.to_local("/usr/lib/python3/site.py"), None);
    }

    #[test]
    fn longest_prefix_wins() {
        let map = SourceMap::new(
            &source(&[("/usr/local/airflow/dags/shared", "/home/me/shared")]),
            "/usr/local/airflow/dags",
        );
        assert_eq!(
            map.to_local("/usr/local/airflow/dags/shared/a.py"),
            Some(PathBuf::from("/home/me/shared/a.py"))
        );
        assert_eq!(
            map.to_local("/usr/local/airflow/dags/b.py"),
            Some(PathBuf::from("/home/me/dags/b.py"))
        );
    }

    #[test]
    fn a_prefix_matches_whole_folders_only() {
        let map = SourceMap::new(&source(&[]), "/opt/airflow/dags");
        assert_eq!(map.to_local("/opt/airflow/dags2/a.py"), None);
        assert_eq!(
            map.to_local("/opt/airflow/dags"),
            Some(PathBuf::from("/home/me/dags"))
        );
    }

    #[test]
    fn parent_components_cannot_leave_the_checkout() {
        let map = SourceMap::new(&source(&[]), "/opt/airflow/dags");
        assert_eq!(map.to_local("/opt/airflow/dags/../../etc/passwd"), None);
        assert_eq!(map.to_local("/opt/airflow/dags/lib/../x.py"), None);
        assert_eq!(
            map.to_local("/opt/airflow/dags/a..b/x.py"),
            Some(PathBuf::from("/home/me/dags/a..b/x.py"))
        );
    }

    #[test]
    fn infers_remote_dags_folder() {
        let files = vec![
            "/opt/airflow/dags/a.py".to_string(),
            "/opt/airflow/dags/sub/b.py".to_string(),
        ];
        assert_eq!(
            infer_remote_dags(&files).as_deref(),
            Some("/opt/airflow/dags")
        );
        assert_eq!(infer_remote_dags(&[]), None);
        assert_eq!(
            infer_remote_dags(&["/a/x.py".to_string(), "/b/y.py".to_string()]),
            None
        );
    }
}
