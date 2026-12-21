//! Compile shared defaults, intervals, inhibition and the fallback route.
use super::{
    Config, ConfigError, Global, InhibitRule, ReloadReport, TimeInterval, Validation, route,
    yaml::{self, Node},
};
use crate::selector::PairSelector;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

pub(super) fn compile_general(value: &serde_yaml_ng::Value) -> Result<Config, ConfigError> {
    let mut validation = Validation {
        problems: yaml::GENERAL.check(value)?,
        warnings: Vec::new(),
    };
    let root = Node::root(value);
    validation.required(&root, "teams_dir");
    let admin_groups = validation.groups(&root, "admin_groups");
    let owner_groups = validation.groups(&root, "owner_groups");
    let resolve_timeout = root.get("global").map_or(DEFAULT_RESOLVE, |global| {
        validation.duration(&global, "resolve_timeout", DEFAULT_RESOLVE, false)
    });
    let max_notification_bytes = root
        .get("global")
        .and_then(|global| global.get("max_notification_bytes"))
        .and_then(|limit| limit.decode(&mut validation))
        .unwrap_or(15_000_000);

    let mut time_intervals = BTreeMap::new();
    let mut interval_names = BTreeSet::new();
    for node in root.list("time_intervals") {
        let name = validation.name(&node, None, &mut interval_names);
        if let Some(entries) = validation.required(&node, "time_intervals") {
            let interval =
                TimeInterval::compile(name.clone().unwrap_or_default(), &entries, &mut validation);
            if let Some(name) = name {
                time_intervals.insert(name, interval);
            }
        }
    }

    let mut rule_names = BTreeSet::new();
    let mut inhibit_rules = Vec::new();
    for (index, node) in root.list("inhibit_rules").iter().enumerate() {
        let name = validation.name(node, Some(format!("rule-{}", index + 1)), &mut rule_names);
        if let Some(source) = validation.required(node, "selector")
            && let Some(text) = source.string()
        {
            match PairSelector::compile(text) {
                Ok(selector) => {
                    if let Some(name) = name {
                        if selector.join_labels().is_empty() {
                            validation.warnings.push(format!(
                                "inhibition rule {name:?} has no indexed label equality and may scan all eligible sources per target"
                            ));
                        }
                        inhibit_rules.push(InhibitRule { name, selector });
                    }
                }
                Err(error) => validation.problem(source.path, error.to_string()),
            }
        }
    }

    let route = validation
        .required(&root, "route")
        .map(|node| route::compile_tree(&node, &time_intervals, &mut validation));
    if !validation.problems.is_empty() {
        return Err(ConfigError {
            problems: validation.problems,
        });
    }
    Ok(Config {
        owner_groups,
        admin_groups,
        global: Global {
            resolve_timeout,
            max_notification_bytes,
        },
        route: route
            .expect("validated configuration has a root route")
            .into_fallback(),
        teams: BTreeMap::new(),
        teams_dir: root
            .text("teams_dir")
            .expect("validated teams directory")
            .to_owned(),
        report: ReloadReport::default(),
        version: [0; 32],
        inhibit_rules,
        time_intervals,
        warnings: validation.warnings,
    })
}

const DEFAULT_RESOLVE: Duration = Duration::from_secs(300);
