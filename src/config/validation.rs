//! Semantic checks shared by the general file and team routes.
use super::{Problem, yaml::Node};
use crate::time::parse_duration;
use std::{collections::BTreeSet, time::Duration};

#[derive(Default)]
pub(super) struct Validation {
    pub(super) problems: Vec<Problem>,
    pub(super) warnings: Vec<String>,
}

impl Validation {
    pub(super) fn groups(&mut self, node: &Node<'_>, key: &str) -> Option<BTreeSet<String>> {
        let list = node.get(key)?;
        let mut groups = BTreeSet::new();
        for item in list.items() {
            let value = item.string().expect("validated group name");
            if value.is_empty() || value.trim() != value || value.contains([',', '\n', '\r']) {
                self.problem(
                    item.path,
                    "expected a nonempty group without commas or surrounding whitespace",
                );
            } else if !groups.insert(value.to_owned()) {
                self.problem(item.path, "duplicate group");
            }
        }
        Some(groups)
    }

    pub(super) fn problem(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.problems.push(Problem::new(path, message));
    }

    pub(super) fn required<'a>(&mut self, node: &Node<'a>, key: &str) -> Option<Node<'a>> {
        let field = node.get(key);
        if field.is_none() {
            self.problem(node.field(key), "required field");
        }
        field
    }

    pub(super) fn name(
        &mut self,
        node: &Node<'_>,
        default: Option<String>,
        names: &mut BTreeSet<String>,
    ) -> Option<String> {
        let name = node.text("name").map(str::to_owned).or(default);
        match name {
            None => self.problem(node.field("name"), "required field"),
            Some(name) if name.is_empty() => {
                self.problem(node.field("name"), "name must not be empty")
            }
            Some(name) if names.insert(name.clone()) => return Some(name),
            Some(_) => self.problem(node.field("name"), "duplicate name"),
        }
        None
    }

    pub(super) fn duration(
        &mut self,
        node: &Node<'_>,
        key: &str,
        default: Duration,
        allow_zero: bool,
    ) -> Duration {
        let Some(field) = node.get(key) else {
            return default;
        };
        match parse_duration(field.string().unwrap_or("0")) {
            Ok(duration) if allow_zero || !duration.is_zero() => return duration,
            Ok(_) => self.problem(field.path, "duration must be greater than zero"),
            Err(error) => self.problem(field.path, error.to_string()),
        }
        default
    }
}
