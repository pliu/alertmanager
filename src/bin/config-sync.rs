//! Publish labelled ConfigMaps as complete file snapshots for Alertmanager.
#[path = "support/shutdown.rs"]
mod shutdown;

use alertmanager::{config, team::TeamId};
use futures_util::StreamExt;
use k8s_openapi::api::core::v1::ConfigMap;
use kube::{
    Api, Client, Config, ResourceExt,
    runtime::{
        WatchStreamExt, reflector,
        watcher::{self, Event},
    },
};
use std::{collections::BTreeMap, fs, os::unix::fs::symlink, path::Path, time::Duration};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const GENERAL: &str = "alertmanager.yml";
const DIRECTORY: &str = "/etc/alertmanager";

fn files<'a>(maps: impl Iterator<Item = &'a ConfigMap>) -> Result<BTreeMap<&'a str, &'a str>> {
    let mut files = BTreeMap::new();
    for map in maps {
        let name = map.name_any();
        let data = map
            .data
            .as_ref()
            .filter(|data| data.len() == 1)
            .ok_or_else(|| format!("{name}: expected exactly one configuration file"))?;
        let (key, yaml) = data.first_key_value().unwrap();
        if name == "rust-alertmanager-general" {
            if key != GENERAL {
                return Err(format!("{name}: expected {GENERAL}").into());
            }
        } else {
            let id = key
                .strip_prefix("team-")
                .and_then(|s| s.strip_suffix(".yml"))
                .ok_or_else(|| format!("{name}: expected team-<id>.yml"))?;
            TeamId::parse(id).map_err(|e| format!("{name}: {e}"))?;
        }
        if files.insert(key.as_str(), yaml.as_str()).is_some() {
            return Err(format!("duplicate configuration for {key}").into());
        }
    }
    if !files.contains_key(GENERAL) || files.len() < 2 {
        return Err("waiting for the general configuration and at least one team".into());
    }
    Ok(files)
}

fn publish<'a>(root: &Path, maps: impl Iterator<Item = &'a ConfigMap>) -> Result<()> {
    let files = files(maps)?;
    let current = root.join("current");
    let stage = tempfile::Builder::new()
        .prefix(".config-")
        .tempdir_in(root)?;
    for (key, yaml) in &files {
        fs::write(stage.path().join(key), yaml)?;
    }
    // Bootstrap is strict. Once running, let Alertmanager retain individual
    // teams and report invalid edits through its normal reload path.
    if !current.exists() {
        config::load(&stage.path().join(GENERAL))?;
    }
    let link = stage.path().join(".next");
    symlink(stage.path().file_name().unwrap(), &link)?;
    fs::rename(link, current)?;
    let active = stage.keep();
    // Also collect generations left behind by a sidecar restart.
    for entry in fs::read_dir(root)? {
        let path = entry?.path();
        if path != active
            && path
                .file_name()
                .unwrap()
                .as_encoded_bytes()
                .starts_with(b".config-")
        {
            fs::remove_dir_all(path)?;
        }
    }
    eprintln!("published {} configuration files", files.len());
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    tokio::select! {
        _ = shutdown::listen() => Ok(()),
        result = sync_config() => result,
    }
}

async fn sync_config() -> Result<()> {
    let client = Client::try_from(Config::incluster()?)?;
    let maps = Api::<ConfigMap>::default_namespaced(client);
    let config = watcher::Config::default().labels("alertmanager-config=rust-alertmanager");
    let (store, writer) = reflector::store();
    let events = reflector(writer, watcher::watcher(maps, config).default_backoff());
    tokio::pin!(events);
    let mut dirty = false;
    // Coalesce bursts of updates and retry failed writes without needing a new event.
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            event = events.next() => match event {
                Some(Ok(Event::Init | Event::InitApply(_))) => dirty = false,
                Some(Ok(Event::InitDone | Event::Apply(_) | Event::Delete(_))) => dirty = true,
                Some(Err(error)) => eprintln!("ConfigMap watch: {error}"),
                None => return Err("ConfigMap watch ended".into()),
            },
            _ = tick.tick(), if dirty => {
                match publish(Path::new(DIRECTORY), store.state().iter().map(AsRef::as_ref)) {
                    Ok(()) => dirty = false,
                    Err(error) => eprintln!("cannot publish ConfigMaps: {error}"),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(name: &str, key: &str, yaml: &str) -> ConfigMap {
        let mut map = ConfigMap::default();
        map.metadata.name = Some(name.into());
        map.data = Some(BTreeMap::from([(key.into(), yaml.into())]));
        map
    }

    fn general() -> ConfigMap {
        map(
            "rust-alertmanager-general",
            GENERAL,
            "teams_dir: .\nroute: {name: fallback, receivers: {slack: test}}",
        )
    }

    const TEAM: &str = "route: {name: root, routes: [{name: test, selector: 'true'}]}";

    #[test]
    fn waits_for_valid_startup_then_uses_normal_reload_semantics() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("current").join(GENERAL);
        let general = general();
        let ops = map("ops", "team-ops.yml", TEAM);
        let invalid = map("ops", "team-ops.yml", "invalid");
        let dev = map("dev", "team-dev.yml", TEAM);
        let sync = |maps: &[&ConfigMap]| publish(dir.path(), maps.iter().copied());
        assert!(sync(&[&general, &invalid]).is_err());
        assert!(!path.exists());
        sync(&[&general, &ops]).unwrap();
        let first = config::load(&path).unwrap();
        sync(&[&general, &invalid, &dev]).unwrap();
        let next = config::reload(&path, &first).unwrap();
        assert_eq!(next.report.retained[0].as_str(), "ops");
        assert_eq!(next.report.applied[0].as_str(), "dev");
        sync(&[&general, &dev]).unwrap();
        assert_eq!(
            config::reload(&path, &next).unwrap().report.removed[0].as_str(),
            "ops"
        );
        assert!(!dir.path().join("current/team-ops.yml").exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn missing_duplicate_or_unsafe_sources_leave_current_intact() {
        let dir = tempfile::tempdir().unwrap();
        let general = general();
        let ops = map("ops", "team-ops.yml", TEAM);
        let sync = |maps: &[&ConfigMap]| publish(dir.path(), maps.iter().copied());
        sync(&[&general, &ops]).unwrap();
        let link = dir.path().join("current");
        let before = fs::read_link(&link).unwrap();
        assert!(sync(&[&ops]).is_err());
        assert!(sync(&[&general]).is_err());
        for key in ["team-ops.yml", GENERAL, "../foo", "team-shared.yml"] {
            assert!(sync(&[&general, &ops, &map("other", key, TEAM)]).is_err());
        }
        assert_eq!(before, fs::read_link(&link).unwrap());
    }
}
