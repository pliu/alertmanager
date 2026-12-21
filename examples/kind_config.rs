//! Render Helm values for the local cluster. Keep ownership defaults here,
//! outside the example configuration used by standalone development.
use alertmanager::config;
use serde_yaml_ng::Value;
use std::{collections::BTreeMap, fs, path::Path};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn document(path: &Path, owner: Option<&str>) -> Result<Value> {
    let mut doc: Value = serde_yaml_ng::from_str(&fs::read_to_string(path)?)?;
    if let Some(owner) = owner
        && doc.get("owner_groups").is_none()
    {
        doc["owner_groups"] = Value::Sequence(vec![owner.into()]);
    }
    Ok(doc)
}

fn project(source: &Path) -> Result<BTreeMap<String, String>> {
    let config = config::load(source)?;
    let mut general = document(source, Some("team-b"))?;
    general["teams_dir"] = ".".into();
    let mut files = BTreeMap::from([(
        "alertmanager.yml".to_owned(),
        serde_yaml_ng::to_string(&general)?,
    )]);
    for (team, declaration) in config.teams {
        let owner = match team.as_str() {
            "payments" => Some("team-a"),
            "platform" => Some("team-b"),
            _ => None,
        };
        let team_doc = document(declaration.path(), owner)?;
        files.insert(
            format!("team-{team}.yml"),
            serde_yaml_ng::to_string(&team_doc)?,
        );
    }

    let dir = tempfile::tempdir()?;
    for (key, text) in &files {
        fs::write(dir.path().join(key), text)?;
    }
    config::load(&dir.path().join("alertmanager.yml"))?;
    Ok(files)
}

fn main() -> Result<()> {
    let files = project(Path::new("examples/alertmanager.yml"))?;
    println!("{}", serde_json::json!({ "files": files }));
    Ok(())
}

#[test]
fn projection_preserves_types_markers_and_explicit_owners() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let general = dir.path().join("alertmanager.yml");
    fs::write(
        &general,
        "teams_dir: teams\nowner_groups: [on]\nroute: {name: fallback, receivers: {slack: yes}}",
    )?;
    for (name, prefix) in [("payments", "---"), ("platform", "owner_groups: [custom]")] {
        let team = dir.path().join("teams").join(name);
        fs::create_dir_all(&team)?;
        fs::write(
            team.join("alertmanager.yml"),
            format!("{prefix}\nroute: {{name: root, routes: [{{name: page, selector: 'true'}}]}}"),
        )?;
    }
    let files = project(&general)?;
    let read = |name: &str| serde_yaml_ng::from_str::<Value>(&files[name]).unwrap();
    let general = read("alertmanager.yml");
    assert_eq!(general["owner_groups"][0], "on");
    assert_eq!(general["route"]["receivers"]["slack"], "yes");
    assert_eq!(read("team-payments.yml")["owner_groups"][0], "team-a");
    assert_eq!(read("team-platform.yml")["owner_groups"][0], "custom");
    Ok(())
}
