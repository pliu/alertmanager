//! Render ConfigMaps for the local cluster. Keep ownership defaults here,
//! outside the example configuration used by standalone development.
use alertmanager::config;
use serde_yaml_ng::Value;
use sha2::{Digest, Sha256};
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

fn manifests(files: BTreeMap<String, String>) -> Result<serde_json::Value> {
    let mut items = Vec::new();
    for (key, yaml) in files {
        if yaml.len() > 1024 * 1024 || key.len() > 253 {
            return Err(format!("{key} exceeds Kubernetes ConfigMap limits").into());
        }
        let name = match key
            .strip_prefix("team-")
            .and_then(|s| s.strip_suffix(".yml"))
        {
            None => "rust-alertmanager-general".to_owned(),
            Some(id) if !id.contains('_') && !id.ends_with('-') && id.len() <= 40 => {
                format!("rust-alertmanager-team-{id}")
            }
            // Some valid team IDs cannot be represented as DNS labels.
            Some(id) => {
                use std::fmt::Write;
                let mut name = String::from("rust-alertmanager-team.hash-");
                for byte in &Sha256::digest(id.as_bytes())[..16] {
                    write!(name, "{byte:02x}")?;
                }
                name
            }
        };
        items.push(serde_json::json!({
            "apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": name, "labels": {
                "alertmanager-config": "rust-alertmanager",
                "app.kubernetes.io/managed-by": "alertmanager-kind"
            }},
            "data": { (key): yaml }
        }));
    }
    Ok(serde_json::json!({"apiVersion":"v1", "kind":"List", "items":items}))
}

fn main() -> Result<()> {
    println!(
        "{}",
        manifests(project(Path::new("examples/alertmanager.yml"))?)?
    );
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

#[test]
fn each_file_has_its_own_size_budget() -> Result<()> {
    let files = BTreeMap::from([
        ("alertmanager.yml".into(), "a".repeat(600_000)),
        ("team-a_b.yml".into(), "b".repeat(600_000)),
        ("team-api.yml".into(), "c".repeat(600_000)),
    ]);
    let maps = manifests(files)?;
    let items = maps["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0]["metadata"]["name"], "rust-alertmanager-general");
    assert!(items[1]["data"]["team-a_b.yml"].is_string());
    assert_eq!(items[2]["metadata"]["name"], "rust-alertmanager-team-api");
    for map in items {
        assert_eq!(
            map["metadata"]["labels"]["alertmanager-config"],
            "rust-alertmanager"
        );
        assert_eq!(map["data"].as_object().unwrap().len(), 1);
    }
    assert!(
        manifests(BTreeMap::from([(
            "team-big.yml".into(),
            "x".repeat(1024 * 1024 + 1)
        )]))
        .is_err()
    );
    Ok(())
}
