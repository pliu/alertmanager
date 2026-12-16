use serde_path_to_error::{Path, Segment};
use serde_yaml_ng::{Deserializer, Value};

use super::{ConfigError, Problem};

#[derive(Clone, Copy)]
pub(super) enum Shape {
    Map(&'static [(&'static str, Shape)]),
    List(&'static Shape),
    Route,
    Receiver,
    InhibitRule,
    Text,
    Duration,
    Bool,
    Unsigned,
    Range,
}

use Shape::*;

const ROUTING: (&str, Shape) = ("route", Route);
const RECEIVERS: (&str, Shape) = ("receivers", List(&Receiver));
pub(super) const TEAM: Shape = Map(&[ROUTING, RECEIVERS]);
pub(super) const GENERAL: Shape = Map(&[
    ("teams_dir", Text),
    (
        "global",
        Map(&[
            ("resolve_timeout", Duration),
            ("max_groups", Unsigned),
            ("max_reload_buffer_alerts", Unsigned),
            ("max_concurrent_webhooks", Unsigned),
        ]),
    ),
    ROUTING,
    RECEIVERS,
    ("inhibit_rules", List(&InhibitRule)),
    ("time_intervals", List(&INTERVAL)),
]);
const ROUTE_FIELDS: &[(&str, Shape)] = &[
    ("name", Text),
    ("selector", Text),
    ("continue", Bool),
    ("receiver", Text),
    ("group_by", List(&Text)),
    ("group_wait", Duration),
    ("group_interval", Duration),
    ("repeat_interval", Duration),
    ("mute_time_intervals", List(&Text)),
    ("active_time_intervals", List(&Text)),
    ("routes", List(&Route)),
];
const RECEIVER_FIELDS: &[(&str, Shape)] = &[("name", Text), ("webhook_configs", List(&WEBHOOK))];
const WEBHOOK: Shape = Map(&[
    ("url", Text),
    ("url_file", Text),
    ("send_resolved", Bool),
    ("timeout", Duration),
    ("http_config", HTTP),
]);
const HTTP: Shape = Map(&[
    (
        "authorization",
        Map(&[
            ("type", Text),
            ("credentials", Text),
            ("credentials_file", Text),
        ]),
    ),
    (
        "basic_auth",
        Map(&[
            ("username", Text),
            ("password", Text),
            ("password_file", Text),
        ]),
    ),
    (
        "tls_config",
        Map(&[
            ("ca_file", Text),
            ("cert_file", Text),
            ("key_file", Text),
            ("insecure_skip_verify", Bool),
        ]),
    ),
]);
const INHIBIT_RULE_FIELDS: &[(&str, Shape)] = &[("name", Text), ("selector", Text)];
const TIME_RANGE: Shape = Map(&[("start_time", Text), ("end_time", Text)]);
const INTERVAL: Shape = Map(&[("name", Text), ("time_intervals", List(&ENTRY))]);
const ENTRY: Shape = Map(&[
    ("location", Text),
    ("times", List(&TIME_RANGE)),
    ("weekdays", List(&Range)),
    ("days_of_month", List(&Range)),
    ("months", List(&Range)),
    ("years", List(&Range)),
]);

impl Shape {
    fn fields(self) -> &'static [(&'static str, Self)] {
        match self {
            Map(fields) => fields,
            Route => ROUTE_FIELDS,
            Receiver => RECEIVER_FIELDS,
            InhibitRule => INHIBIT_RULE_FIELDS,
            _ => &[],
        }
    }

    fn field(self, key: &str) -> Option<Self> {
        self.fields()
            .iter()
            .find_map(|(name, shape)| (*name == key).then_some(*shape))
    }

    pub(super) fn read(self, source: &str) -> Result<Value, ConfigError> {
        let mut documents = Deserializer::from_str(source);
        let Some(document) = documents.next() else {
            return Err(Problem::new("", "expected a YAML mapping").into());
        };
        let value = serde_path_to_error::deserialize(document).map_err(|error| {
            let inner = error.inner();
            // Keep the diagnostic category and position. YAML errors can echo input values.
            let diagnostic = inner.to_string();
            let detail = if diagnostic.contains("duplicate entry ") {
                "duplicate YAML key"
            } else {
                "invalid YAML"
            };
            let duplicate = diagnostic
                .split_once("duplicate entry with key \"")
                .and_then(|(_, tail)| tail.split_once('"'))
                .map(|(key, _)| key);
            let path = error_path(self, error.path(), duplicate);
            let message = inner.location().map_or_else(
                || detail.to_owned(),
                |at| format!("{detail} at line {}, column {}", at.line(), at.column()),
            );
            Problem::new(path, message)
        })?;
        if documents.next().is_some() {
            return Err(Problem::new("", "expected a single YAML document").into());
        }
        Ok(value)
    }

    // Keep collecting errors in independent branches. Only run semantic
    // compilation when the values have the types expected by the compiler.
    pub(super) fn check(self, value: &Value) -> Result<Vec<Problem>, ConfigError> {
        let mut problems = Vec::new();
        if check_value(&Node::root(value), self, &mut problems) {
            Ok(problems)
        } else {
            Err(ConfigError { problems })
        }
    }
}

fn error_path(root: Shape, segments: &Path, duplicate: Option<&str>) -> String {
    let mut path = String::new();
    let mut shape = Some(root);
    for segment in segments {
        match (segment, shape) {
            (Segment::Map { key }, current)
                if is_plain_key(key) && current.is_none_or(|shape| !shape.fields().is_empty()) =>
            {
                path = field_path(&path, key);
                shape = current.and_then(|shape| shape.field(key));
            }
            (Segment::Seq { index }, None) => path.push_str(&format!("[{index}]")),
            (Segment::Seq { index }, Some(List(item))) => {
                path.push_str(&format!("[{index}]"));
                shape = Some(*item);
            }
            // Malformed flow keys and mappings in scalar fields can contain secret text.
            _ => return path,
        }
    }
    if let Some(key) = duplicate
        && shape.and_then(|shape| shape.field(key)).is_some()
    {
        return field_path(&path, key);
    }
    path
}

fn is_plain_key(key: &str) -> bool {
    let mut bytes = key.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn field_path(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

fn check_value(node: &Node<'_>, shape: Shape, problems: &mut Vec<Problem>) -> bool {
    let invalid = |problems: &mut Vec<Problem>, expected: &str| {
        problems.push(Problem::new(&node.path, format!("expected {expected}")));
        false
    };
    let mut valid = true;
    match shape {
        Map(_) | Route | Receiver | InhibitRule => {
            let Some(map) = node.value.as_mapping() else {
                return invalid(problems, "a mapping");
            };
            for (key, value) in map {
                let Some(key) = key.as_str() else {
                    valid = invalid(problems, "string mapping keys");
                    continue;
                };
                if let Some(field_shape) = shape.field(key) {
                    let child = Node {
                        path: node.field(key),
                        value,
                    };
                    valid &= check_value(&child, field_shape, problems);
                } else {
                    let message = unknown_field(shape, node.path.is_empty(), key);
                    // With no space after a colon, YAML can read a field and its value as one key.
                    let path = if is_plain_key(key) {
                        node.field(key)
                    } else {
                        node.path.clone()
                    };
                    problems.push(Problem::new(path, message));
                }
            }
        }
        List(item) => {
            if !node.value.is_sequence() {
                return invalid(problems, "a sequence");
            }
            for child in node.items() {
                valid &= check_value(&child, *item, problems);
            }
        }
        Text if !node.value.is_string() => return invalid(problems, "a string"),
        Duration if !node.value.is_string() && node.value.as_u64() != Some(0) => {
            return invalid(problems, "a duration string or 0");
        }
        Bool if !node.value.is_bool() => return invalid(problems, "a boolean"),
        Unsigned if node.value.as_u64().is_none() => {
            return invalid(problems, "a non-negative integer");
        }
        Range if !node.value.is_string() && node.value.as_i64().is_none() => {
            return invalid(problems, "an integer or range string");
        }
        _ => {}
    }
    valid
}

fn unknown_field(shape: Shape, root: bool, key: &str) -> &'static str {
    if matches!(shape, Route) && matches!(key, "match" | "match_re" | "matchers") {
        return r#"legacy matchers are unsupported. Use a CEL selector such as labels.team == "db""#;
    }
    if matches!(shape, InhibitRule)
        && matches!(
            key,
            "source_match"
                | "source_match_re"
                | "source_matchers"
                | "target_match"
                | "target_match_re"
                | "target_matchers"
                | "equal"
        )
    {
        return "legacy matchers are unsupported. Use a CEL selector such as source.labels.team == target.labels.team";
    }
    if (root && key == "templates") || (matches!(shape, Receiver) && key.ends_with("_configs")) {
        return "not supported";
    }
    "unknown key"
}

pub(super) struct Node<'a> {
    value: &'a Value,
    pub path: String,
}

impl<'a> Node<'a> {
    pub fn root(value: &'a Value) -> Self {
        Self {
            value,
            path: String::new(),
        }
    }

    pub fn route(value: &'a Value) -> Self {
        Self {
            value,
            path: "route".into(),
        }
    }

    pub fn decode<T: serde::de::DeserializeOwned>(
        &self,
        validation: &mut super::Validation,
    ) -> Option<T> {
        serde_yaml_ng::from_value(self.value.clone())
            .map_err(|_| {
                validation.problem(&self.path, "invalid field type");
            })
            .ok()
    }

    pub fn field(&self, key: &str) -> String {
        field_path(&self.path, key)
    }

    pub fn get(&self, key: &str) -> Option<Self> {
        Some(Self {
            value: self.value.get(key)?,
            path: self.field(key),
        })
    }

    pub fn string(&self) -> Option<&'a str> {
        self.value.as_str()
    }

    pub fn unsigned(&self) -> Option<u64> {
        self.value.as_u64()
    }

    pub fn text(&self, key: &str) -> Option<&'a str> {
        self.value.get(key)?.as_str()
    }

    pub fn boolean(&self, key: &str, default: bool) -> bool {
        self.value
            .get(key)
            .and_then(Value::as_bool)
            .unwrap_or(default)
    }

    pub fn items(&self) -> impl Iterator<Item = Self> + '_ {
        self.value
            .as_sequence()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(index, value)| Self {
                value,
                path: format!("{}[{index}]", self.path),
            })
    }

    pub fn list(&self, key: &str) -> Vec<Self> {
        self.get(key)
            .map_or_else(Vec::new, |list| list.items().collect())
    }
}
