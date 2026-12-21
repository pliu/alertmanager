//! Discover each team independently. A failed directory scan is fatal,
//! while invalid names are reported separately from addressable teams.
use super::{ConfigError, Problem, TeamId};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, PartialEq, Eq)]
pub struct Source {
    pub path: PathBuf,
    pub yaml: Result<String, ConfigError>,
}

impl Source {
    pub fn read(path: PathBuf) -> Self {
        let yaml = fs::read_to_string(&path).map_err(|e| {
            Problem::new(
                path.display().to_string(),
                format!("cannot read configuration: {}", e.kind()),
            )
            .into()
        });
        Self { path, yaml }
    }
    pub fn base(&self) -> &Path {
        self.path.parent().unwrap_or(Path::new(""))
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Discovery {
    pub teams: BTreeMap<TeamId, Source>,
    pub invalid_names: Vec<Problem>,
}

pub fn discover(base: &Path, directory: &str) -> Result<Discovery, ConfigError> {
    if directory.trim().is_empty() {
        return Err(Problem::new("teams_dir", "expected a nonempty directory path").into());
    }
    let root = base.join(directory);
    let scan_error = |e: std::io::Error| {
        Problem::new(
            "teams_dir",
            format!("cannot enumerate {}: {}", root.display(), e.kind()),
        )
    };
    let mut teams = BTreeMap::new();
    let mut invalid_names = Vec::new();
    for entry in fs::read_dir(&root).map_err(scan_error)? {
        let entry = entry.map_err(scan_error)?;
        let name = entry.file_name();
        if name.as_encoded_bytes().starts_with(b".") {
            continue;
        }
        // Support projected configuration directories, retaining the link name as ID.
        let kind = fs::metadata(entry.path()).map_err(scan_error)?.file_type();
        if kind.is_file() {
            continue;
        }
        if !kind.is_dir() {
            return Err(Problem::new(
                "teams_dir",
                format!(
                    "expected a real team directory at {}",
                    entry.path().display()
                ),
            )
            .into());
        }
        let id = match name
            .to_str()
            .ok_or("team directory name is not UTF-8")
            .and_then(TeamId::parse)
        {
            Ok(id) => id,
            Err(msg) => {
                invalid_names.push(Problem::new("teams_dir", format!("{name:?}: {msg}")));
                continue;
            }
        };
        teams.insert(id, Source::read(entry.path().join("alertmanager.yml")));
    }
    invalid_names.sort_by(|a, b| a.message.cmp(&b.message));
    if teams.is_empty() {
        invalid_names.push(Problem::new("teams_dir", "no team directories found"));
        return Err(ConfigError {
            problems: invalid_names,
        });
    }
    Ok(Discovery {
        teams,
        invalid_names,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn discovery_reads_a_fresh_ordered_snapshot_with_local_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path();
        let dir = base.join("teams");
        let scan = || discover(base, "teams").map(|scan| scan.teams);
        assert!(
            discover(base, " ")
                .err()
                .unwrap()
                .to_string()
                .contains("nonempty")
        );
        assert!(
            scan()
                .err()
                .unwrap()
                .to_string()
                .contains("cannot enumerate")
        );
        fs::create_dir_all(dir.join(".internal")).unwrap();
        fs::write(dir.join("README"), "skip").unwrap();
        assert!(
            scan()
                .err()
                .unwrap()
                .to_string()
                .contains("no team directories")
        );
        fs::create_dir(dir.join("zulu")).unwrap();
        fs::create_dir(dir.join("alpha")).unwrap();
        fs::write(dir.join("alpha/alertmanager.yml"), "a").unwrap();
        let first = scan().unwrap();
        let mut files = first.iter();
        let (id, source) = files.next().unwrap();
        assert_eq!(id.as_str(), "alpha");
        assert_eq!(source.base(), dir.join("alpha"));
        assert_eq!(source.yaml.as_ref().unwrap(), "a");
        assert!(
            files
                .next()
                .unwrap()
                .1
                .yaml
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("zulu/alertmanager.yml")
        );
        fs::create_dir(dir.join("zulu/alertmanager.yml")).unwrap();
        assert!(scan().unwrap().values().last().unwrap().yaml.is_err());
        fs::remove_dir(dir.join("zulu/alertmanager.yml")).unwrap();
        fs::write(dir.join("zulu/alertmanager.yml"), [0xff]).unwrap();
        assert!(scan().unwrap().values().last().unwrap().yaml.is_err());
        fs::write(dir.join("zulu/alertmanager.yml"), "recovered").unwrap();
        assert_eq!(
            scan()
                .unwrap()
                .values()
                .last()
                .unwrap()
                .yaml
                .as_ref()
                .unwrap(),
            "recovered"
        );
        fs::rename(dir.join("zulu"), dir.join("beta")).unwrap();
        assert_eq!(
            scan()
                .unwrap()
                .keys()
                .map(TeamId::as_str)
                .collect::<Vec<_>>(),
            ["alpha", "beta"]
        );
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.join("beta"), dir.join("linked")).unwrap();
            assert_eq!(scan().unwrap().len(), 3);
        }
        fs::create_dir(dir.join("shared")).unwrap();
        assert!(
            discover(base, "teams").unwrap().invalid_names[0]
                .to_string()
                .contains("shared")
        );
    }
}
