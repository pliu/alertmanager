//! Discover each team independently. A failed directory scan is fatal,
//! as is an unaddressable team name. File failures can be retained by ID,
//! whereas a missing file in a listed directory is a team-local error.
use super::{ConfigError, Problem, TeamId};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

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

pub fn discover(base: &Path, directory: &str) -> Result<BTreeMap<TeamId, Source>, ConfigError> {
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
        let name = name
            .to_str()
            .ok_or_else(|| Problem::new("teams_dir", "team directory name is not UTF-8"))?;
        let id = TeamId::parse(name)
            .map_err(|msg| Problem::new("teams_dir", format!("{name:?}: {msg}")))?;
        teams.insert(id, Source::read(entry.path().join("alertmanager.yml")));
    }
    if teams.is_empty() {
        return Err(Problem::new("teams_dir", "no team directories found").into());
    }
    Ok(teams)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn discovery_reads_a_fresh_ordered_snapshot_with_local_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path();
        let dir = base.join("teams");
        let scan = || discover(base, "teams");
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
        assert!(scan().err().unwrap().to_string().contains("shared"));
    }
}
