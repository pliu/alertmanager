# Config

## Responsibility

Validates the general file and team trees and produces an immutable `Config` with compiled selectors. The router and active groups share these nodes. Nodes own their time-window checks. Reload retains the last valid declaration for an invalid team and recompiles it against the new general defaults and named intervals.

`config/watch.rs` requires matching observations at startup and detects stable edits, including reversions after a failed reload. `config/load.rs` captures the files and selects team versions. `config/general.rs` compiles shared settings and the fallback route. `config/teams.rs` binds new or retained declarations to the current route defaults and intervals. `config/validation.rs` contains shared semantic checks. `config/effective.rs` renders the active configuration for operators. Shared team identity and ownership types live in `src/team.rs`.

The general file and each team file support [owner groups](../team-routing.md#team-permissions) at the top level. Only the general file accepts `admin_groups`. Group settings are part of the same validated generation as routing.

## Interface

```rust
pub fn load(path: &Path) -> Result<Config, ConfigError>;
pub fn reload(path: &Path, previous: &Config) -> Result<Config, ConfigError>;

pub struct Global {
    pub resolve_timeout: Duration,
    pub max_notification_bytes: usize,
}
pub struct Config {
    pub global: Global,
    pub route: Arc<RouteConfig>,
    pub teams_dir: String,
    pub teams: BTreeMap<TeamId, Team>,
    pub report: ReloadReport,
    pub inhibit_rules: Vec<InhibitRule>,
    pub time_intervals: BTreeMap<String, TimeInterval>,
    pub warnings: Vec<String>,
}
impl Config {
    /// Count the general fallback and every team branch, including idle nodes.
    pub fn route_count(&self) -> usize;
    /// Unique map keys across nodes that can produce groups.
    pub fn receiver_names(&self) -> BTreeSet<String>;
    /// The effective configuration as YAML, including each node’s receiver map.
    pub fn to_redacted_yaml(&self) -> String;
}

pub struct TeamRoot {
    pub name: String,
    pub options: RouteOptions,
    pub routes: Vec<Arc<RouteConfig>>,
}
pub struct RouteConfig {
    pub team: Option<TeamId>,
    pub id: String,
    pub name: String,
    pub receivers: BTreeMap<String, String>,
    pub selector: Option<Selector>,        // None only for the root
    pub continue_matching: bool,
    pub options: RouteOptions,
    pub mute_time_intervals: Vec<TimeInterval>,
    pub active_time_intervals: Vec<TimeInterval>,
    pub routes: Vec<Arc<RouteConfig>>,
}
pub struct RouteOptions {
    pub group_by: GroupBy,
    pub group_wait: Duration,
    pub group_interval: Duration,
    pub repeat_interval: Duration,
}
pub enum GroupBy { All, Labels(BTreeSet<String>) }

pub struct InhibitRule { pub name: String, pub selector: PairSelector }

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
  max_notification_bytes: 15000000  # compact JSON budget per event

route:                         # required
  name: fallback
  receivers: {slack: fallback}
  group_by: [alertname]        # default: no labels; ["..."] means all labels
  group_wait: 30s              # the values shown are the defaults
  group_interval: 5m
  repeat_interval: 4h

inhibit_rules:
  - name: node-down            # optional, default "rule-<position from 1>"
    selector: source.labels.alertname == "NodeDown" && source.labels.node == target.labels.node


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
      receivers: {slack: database}
      mute_time_intervals: [weekends]   # not inherited
      active_time_intervals: []         # not inherited
      routes: []
```

## Interactions

- The server initializes `Watcher` from the strict startup snapshot and logs `warnings`. Each stable change is validated against the active configuration.
- `cli` uses `load` for `check-config` and `config routes test`, so that results agree with the server.
- `dispatch`, `inhibition` and `notify` are built from `Config`. Each route holds the validated calendar references. The effective YAML lists their names.
- Each node can supply a `receivers` map. The queue, API and UI expose its values. Keep credentials in the consuming module.

## Behavior

### Validation

General and team files use separate schemas for field validation and YAML error paths. Both use the same route schema. Validation collects type errors across sibling fields and list items in one pass. Unknown keys and duplicate YAML keys are errors. After the file has the right structure, all remaining problems are collected and reported together. Errors are:

- a child route without `selector`; or the root with `selector`, `continue`, or time intervals
- a selector that does not compile; the message includes the selector's own position
- an undefined time interval, a duplicate route, rule or interval name, or an empty name
- a `receivers` value other than a map with nonblank string keys and string values
- `group_by` with `...` together with other names, or with a duplicate
- A `global.max_notification_bytes` value other than a positive integer
- `group_interval`, `repeat_interval` or `resolve_timeout` of zero (`group_wait` may be zero)

Route and inhibition rules use CEL selectors. Matcher keys such as `matchers` and `source_match` are unknown fields. See the [selector examples](selector.md).

Top-level `receivers`, singular `receiver` references and inline integration blocks are unsupported.

Warnings, which do not prevent loading:

- an inhibition rule without an indexed label equality may scan all eligible sources per target
- `repeat_interval` shorter than `group_interval`

### Inheritance

Every node requires a `name` unique within its tree, including the root. Names cannot be empty or contain slashes, control characters or surrounding whitespace.

Each node uses only its own `receivers` map. The default is `{}`, including when a parent or the general fallback has destinations. Maps never merge.

A child route inherits `group_by`, `group_wait`, `group_interval` and `repeat_interval` from its parent unless it sets them. An explicit `group_by: []` puts all alerts of the route into one group.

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
