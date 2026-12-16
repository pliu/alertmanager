# Config

## Responsibility

Validates the general file and team trees and produces an immutable `Config` with compiled selectors. Evaluates time intervals.

## Interface

```rust
pub fn load(path: &Path) -> Result<Config, ConfigError>;
pub fn reload(path: &Path, previous: &Config) -> Result<Config, ConfigError>;

pub struct Global {
    pub resolve_timeout: Duration,
    pub max_groups: usize,
    pub max_reload_buffer_alerts: usize,
    pub max_concurrent_webhooks: usize,
}
pub struct Config {
    pub global: Global,
    pub route: RouteConfig,
    pub teams_dir: String,
    pub teams: BTreeMap<TeamId, Team>,
    pub report: ReloadReport,
    pub receivers: BTreeMap<String, Arc<Receiver>>,
    pub inhibit_rules: Vec<InhibitRule>,
    pub time_intervals: BTreeMap<String, TimeInterval>,
    pub warnings: Vec<String>,
}
impl Config {
    /// Count the general fallback and every team branch, including idle nodes.
    pub fn route_count(&self) -> usize;
    /// The effective configuration as YAML, with secrets replaced by "<secret>".
    pub fn to_redacted_yaml(&self) -> String;
}

pub struct RouteConfig {
    pub name: String,
    pub selector: Option<Selector>,        // None only for the root
    pub continue_matching: bool,
    pub options: RouteOptions,
    pub mute_time_intervals: Vec<TimeInterval>,
    pub active_time_intervals: Vec<TimeInterval>,
    pub routes: Vec<RouteConfig>,
}
pub struct RouteOptions {
    pub receiver: String,
    pub group_by: GroupBy,
    pub group_wait: Duration,
    pub group_interval: Duration,
    pub repeat_interval: Duration,
}
pub enum GroupBy { All, Labels(BTreeSet<String>) }

pub struct InhibitRule { pub name: String, pub selector: PairSelector }
pub struct Receiver { pub name: String, pub webhooks: Vec<Arc<WebhookConfig>> }

impl TimeInterval { pub fn contains(&self, at: DateTime<Utc>) -> bool; }

/// One or more problems, each with a path such as "route.routes[2].selector".
pub struct ConfigError { pub problems: Vec<Problem> }
pub struct Problem { pub path: String, pub message: String }
```

### File format

```yaml
# alertmanager.yml
teams_dir: teams
global:
  resolve_timeout: 5m          # for alerts sent without an end time
  max_groups: 0               # 0 allows unlimited live groups
  max_reload_buffer_alerts: 0 # 0 allows unlimited distinct submissions during drain
  max_concurrent_webhooks: 64 # active attempts across all receivers

route:                         # required
  name: fallback
  receiver: default            # fallback when no team matches
  group_by: [alertname]        # default: no labels; ["..."] means all labels
  group_wait: 30s              # the values shown are the defaults
  group_interval: 5m
  repeat_interval: 4h

inhibit_rules:
  - name: node-down            # optional, default "rule-<position from 1>"
    selector: source.labels.alertname == "NodeDown" && source.labels.node == target.labels.node

receivers:                     # required
  - name: default              # a receiver without webhooks discards notifications
  - name: db
    webhook_configs:
      - url: https://hooks.internal/db  # exactly one of url and url_file
        send_resolved: true
        timeout: 10s                    # for one attempt
        http_config:
          authorization:                # or basic_auth, not both
            type: Bearer
            credentials_file: token     # or credentials
          # basic_auth: { username: am, password_file: pw }   # or password
          tls_config:
            ca_file: ca.pem
            cert_file: client.pem       # cert_file and key_file go together
            key_file: client.key
            insecure_skip_verify: false

time_intervals:
  - name: weekends
    time_intervals:
      - weekdays: ["saturday", "sunday"]
        location: Europe/Berlin         # IANA name, default UTC
```

Add `teams/data/alertmanager.yml` with the following tree. See [team routing](../team-routing.md) for naming, discovery and reload rules.

```yaml
# teams/data/alertmanager.yml
route:
  name: data
  routes:
    - name: database
      selector: labels.team == "db"     # required in every child route
      continue: false
      receiver: shared/db
      mute_time_intervals: [weekends]   # not inherited
      active_time_intervals: []         # not inherited
      routes: []
```

## Interactions

- `server` uses `load` at startup and `reload` with the active config on reload, and logs `warnings`.
- `cli` uses `load` for `check-config` and `config routes test`, so that results agree with the server.
- `dispatch`, `inhibition` and `notify` are built from `Config`. Each route holds the validated calendar references. The effective YAML lists their names.
- A webhook with `ca_file` trusts only that bundle. Omitting the field uses the built-in roots. Configuration loading checks the client certificate against its key and validates inline authorization headers. Rotating URL and token files are read on each attempt.

## Behavior

### Validation

General and team files use separate schemas for field validation and YAML error paths. Both share the route and receiver definitions. Validation collects type errors across sibling fields and list items in one pass. Unknown keys and duplicate YAML keys are errors. After the file has the right structure, all remaining problems are collected and reported together. Errors are:

- a child route without `selector`; or the root with `selector`, `continue`, or time intervals
- a selector that does not compile; the message includes the selector's own position
- a reference to an undefined receiver or time interval; a duplicate receiver, rule or interval name; an empty name
- `group_by` with `...` together with other names, or with a duplicate
- a negative `max_groups` or `max_reload_buffer_alerts`, or a `max_concurrent_webhooks` outside the positive range supported by Tokio semaphores
- `group_interval`, `repeat_interval`, `resolve_timeout` or webhook `timeout` of zero (`group_wait` may be zero)
- a URL that is not absolute `http` or `https`
- invalid combinations, as noted in the example
- a CA, certificate or key file that cannot be read or parsed

`url_file`, `credentials_file` and `password_file` are read for every attempt to send, so that secrets can be rotated. They are not required to exist when loading. Their content is trimmed. Resolve paths relative to the file declaring each receiver.

These keys of the original get their own message, with a short example of the CEL form:

- in routes: `match`, `match_re`, `matchers`
- in inhibition rules: `source_match`, `source_match_re`, `source_matchers`, the same three for `target`, and `equal`

Other receiver types and `templates` get a message that they are not supported.

Warnings, which do not prevent loading:

- an inhibition rule without any join labels: "compares every pair of alerts"
- `repeat_interval` shorter than `group_interval`
- an unused receiver

### Inheritance

Every node requires a `name` unique within its tree, including the root. Names cannot be empty or contain slashes, control characters or surrounding whitespace.

A child route inherits `receiver`, `group_by`, `group_wait`, `group_interval` and `repeat_interval` from its parent unless it sets them. An explicit `group_by: []` puts all alerts of the route into one group.

### Time intervals

A named interval has a list of entries and contains a time if any entry does. An entry contains a time if all its fields do, and a field if any of its ranges does. An absent field allows everything. All fields are evaluated in the entry's `location`.

| Field | Format |
|---|---|
| `times` | List of `{start_time: "09:00", end_time: "17:00"}`. The end is exclusive and may be `24:00`. The start must be before the end, so a range over midnight needs two entries. |
| `weekdays` | `monday` or `monday:friday`, from Sunday to Saturday |
| `days_of_month` | `1:5`, `-3:-1`; negative numbers count from the end of the month. 0 and values beyond 31 are errors. Ranges are cut to the length of the month. |
| `months` | `january:march`, `1:3` or a single value |
| `years` | `2026` or `2026:2028` |

Ranges include both ends, except for `times`. A range whose start is after its end is an error. For `days_of_month`, this is checked when both numbers have the same sign. With mixed signs, a range that is reversed in a particular month contains no day of it.

### Secrets

URLs, passwords and credentials are held in a `Secret` type whose `Debug`, `Display` and serialization give `<secret>`.
