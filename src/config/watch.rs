//! Compare file contents, including discovery failures and rejected edits.
//! The active config alone cannot tell us when a rejected edit is reverted.
use super::{Config, ConfigError, Snapshot};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

pub struct Watcher {
    path: PathBuf,
    attempted: Option<Snapshot>,
    pending: Option<Snapshot>,
}

impl Watcher {
    pub fn start(path: &Path) -> Result<(Config, Self), ConfigError> {
        // A projected volume can switch generations between any two file
        // reads. Require matching observations before serving the first one.
        let mut attempted = Snapshot::read(path, None);
        for retry in 0..3 {
            let current = Snapshot::read(path, Some(&attempted));
            if current == attempted {
                break;
            }
            if retry == 2 {
                return Err(super::Problem::new(
                    path.display().to_string(),
                    "configuration kept changing during startup",
                )
                .into());
            }
            attempted = current;
        }
        let config = attempted.clone().select(None)?;
        Ok((
            config,
            Self {
                path: path.to_owned(),
                attempted: Some(attempted),
                pending: None,
            },
        ))
    }

    fn poll(&mut self) -> Option<Snapshot> {
        let last = self.pending.as_ref().or(self.attempted.as_ref());
        let current = Snapshot::read(&self.path, last);
        if self.attempted.as_ref() == Some(&current) {
            self.pending = None;
        } else if self.pending.as_ref() == Some(&current) {
            self.attempted = self.pending.take();
            return Some(current);
        } else {
            self.pending = Some(current);
        }
        None
    }

    pub(crate) fn retry(&mut self) {
        self.attempted = None;
    }

    pub(crate) async fn next_change(mut self) -> (Self, Snapshot) {
        loop {
            let delay = if self.pending.is_some() {
                Duration::from_millis(200)
            } else {
                Duration::from_secs(1)
            };
            tokio::time::sleep(delay).await;
            let (watcher, change) = tokio::task::spawn_blocking(move || {
                let change = self.poll();
                (self, change)
            })
            .await
            .expect("configuration poll panicked");
            self = watcher;
            if let Some(change) = change {
                return (self, change);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn only_stable_edits_trigger_and_reverting_a_rejection_reloads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alertmanager.yml");
        let team = dir.path().join("teams/ops");
        fs::create_dir_all(&team).unwrap();
        fs::write(&path, "teams_dir: teams\nroute: {name: fallback}").unwrap();
        let file = team.join("alertmanager.yml");
        let good = "route: {name: root, routes: [{name: main, selector: 'true'}]}";
        fs::write(&file, good).unwrap();
        let (config, mut watcher) = Watcher::start(&path).unwrap();
        assert!(watcher.poll().is_none());
        fs::write(&file, "route:").unwrap();
        assert!(watcher.poll().is_none());
        fs::write(&file, good).unwrap();
        assert!(watcher.poll().is_none());
        fs::remove_file(&file).unwrap();
        assert!(watcher.poll().is_none());
        assert!(watcher.poll().unwrap().select(Some(&config)).is_err());
        assert!(watcher.poll().is_none());
        fs::write(&file, good).unwrap();
        assert!(watcher.poll().is_none());
        let restored = watcher.poll().unwrap();
        fs::write(&file, "broken").unwrap();
        assert!(restored.select(Some(&config)).is_ok());
    }
}
