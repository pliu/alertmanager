# Alertmanager in Rust: Overview

This project is a single-instance reimplementation of Prometheus Alertmanager. It receives alerts from Prometheus, groups them, suppresses those that are silenced, inhibited or outside their allowed time, and publishes eligible snapshots to a [notification queue](modules/notify.md).

Every team evaluates each alert using its own [routing tree](team-routing.md). Routes, silences, inhibition rules and API filters use [CEL](https://cel.dev). The general file sets defaults and a fallback for unmatched alerts.

```yaml
# alertmanager.yml
teams_dir: teams
route:
  name: fallback
  receivers: {slack: fallback}
  group_by: [alertname, cluster]
inhibit_rules:
  - name: critical-hides-warning
    selector: >-
      source.labels.severity == "critical" && target.labels.severity == "warning"
      && source.labels.cluster == target.labels.cluster
```

Add the following tree in `teams/data/alertmanager.yml`.

```yaml
# teams/data/alertmanager.yml
route:
  name: data
  routes:
    - name: critical
      selector: labels.severity == "critical" && labels.team in ["db", "storage"]
      receivers: {slack: data/db-oncall}
```

## Scope

| Included | Not included |
|---|---|
| Alert ingestion compatible with Prometheus (`POST /api/v2/alerts`) | Label matchers in any form; they are rejected with an explanation |
| Routing tree, grouping, repeat and resolved notifications | Direct delivery to integrations |
| Silences, inhibition, mute and active time intervals | Custom templates and an embedded durable broker |
| Silences and notification log kept across restarts | Clustering and state replication |
| HTTP API, `amtool`, web UI and team authorization | Embedded identity provider or TLS termination |

Clients that read or write silences or pass filters in matcher form do not work with this version. That includes the original `amtool`, the original UI and Grafana's silence editor. Prometheus only posts alerts, so it works unchanged.

## Modules

The project is one Cargo package (edition 2024) with a library and five binaries. Each module below is a Rust module in `src/`, except where noted.

| Module | Purpose |
|---|---|
| [selector](modules/selector.md) | Compiles and evaluates CEL expressions over labels |
| [labels](modules/alerts.md) | Canonical labels, fingerprints and CEL label maps |
| [alerts](modules/alerts.md) | Alert revisions and the in-memory alert store |
| [auth](../src/auth.rs) | Reads identity from the trusted proxy and resolves access against a configuration snapshot |
| [team](../src/team.rs) | Team IDs, fallback ownership and team filters |
| [config](modules/config.md) | Loads general and team files and compiles the routing trees and time intervals |
| [store](modules/store.md) | Persists silences, notification history and the local outbox |
| [silences](modules/silences.md) | Silence lifecycle and matching |
| [inhibition](modules/inhibition.md) | Decides whether one alert mutes another |
| [suppression](../src/suppression.rs) | Combines team silences with global inhibition |
| [dispatch](modules/dispatch.md) | Routing tree, alert groups and their timers |
| [notify](modules/notify.md) | Muting, deduplication and atomic notification commits |
| [notification_event](modules/notify.md#publishing-interface) | Immutable event shared by the notifier, store and queue |
| [publisher](modules/notify.md#publishing-interface) | Reads pending events, publishes to the queue and records acknowledgements or retries |
| [queue](modules/notify.md#publishing-interface) | Queue interface, Kafka producer and bounded development channel |
| [pipeline](modules/server.md#ingestion) | Coordinates ingestion, consistent snapshots, maintenance and configuration changes |
| [api](modules/api.md) | HTTP API |
| [ui](modules/ui.md) | Web UI, static files in `ui/` embedded in the server binary |
| [cli](modules/cli.md) | The `amtool` binary, `src/bin/amtool/main.rs` |
| [server](modules/server.md) | HTTP endpoints for readiness and metrics |
| [metrics](modules/server.md#metrics) | Prometheus registry, publication counters and snapshot encoding |
| [selector_diagnostics](../src/selector_diagnostics.rs) | Counts and rate-limits reports of CEL evaluation errors |
| [config-sync](../src/bin/config-sync.rs) | Kubernetes sidecar that publishes labeled ConfigMaps to the server's configuration directory |
| [alertmanager-mcp](modules/mcp.md) | Independent HTTP MCP server for queries against periodically refreshed snapshots |
| [canary](../src/bin/canary/main.rs) | Independent sender and Kafka verifier for the kind deployment |
| [alertmanager](../src/bin/alertmanager.rs) | Server startup, configuration monitoring, signals and shutdown |

### Main dependencies

| Crate | Used for |
|---|---|
| `tokio`, `axum`, `reqwest` (rustls) | Async runtime, HTTP server, HTTP client |
| `cel` 0.16, `regex`, `lru` | CEL parsing and evaluation, cached regular expressions |
| `confluent-kafka` | Native Rust producer for Kafka notifications |
| `redb` | Embedded database, pure Rust, one file |
| `serde`, `serde_json`, `serde_yaml_ng` | JSON and YAML |
| `chrono`, `chrono-tz` | Timestamps and time zones |
| `clap`, `tracing`, `prometheus`, `rust-embed`, `uuid`, `thiserror`, `async-trait` | CLI, logs, metrics, embedded UI, IDs, errors, async traits |

Pin `cel` to `=0.16.1`. Its minor versions contain breaking changes, and the selector module uses its syntax tree directly.

## Interactions

```mermaid
flowchart LR
  P[Prometheus] --> API[api]
  UI[ui] --> API
  CLI[cli] --> API
  API --> R[pipeline]
  R --> A[alerts]
  API -->|read or expire| S[silences]
  R -->|create or edit| S
  R --> D[dispatch]
  D --> N[notify]
  N --> M[suppression]
  API --> M
  R --> Metrics[metrics]
  Metrics --> M
  M --> I[inhibition]
  M --> S
  N --> ST[store]
  S --> ST
  ST --> B[Outbox publisher]
  B --> W[Notification queue]
```

- `selector` is used by `config`, `silences`, `inhibition`, `dispatch` and `api`. Both `selector` and `alerts` use the CEL label map from `labels`.
- `config` produces one immutable `Config`. Each pipeline shares its compiled nodes with its dispatcher. Reload replaces the pipeline while one publisher continues draining committed events.
- The alert store, the state store and silences live for the whole process and survive reloads.
- The dispatcher caches route targets and matching inhibition source keys by fingerprint within one generation. The pipeline submits batches to the alert store in registration order. The store merges all revisions under one lock. Dispatch updates inhibition sources and group membership together.
- API queries and metrics use the same suppression calculation. Inhibition is global. A silence suppresses the aggregate alert only when every selected team silences it. Group views also apply that node’s time windows. The API router owns its filter cache.
- During reload, the replacement accepts submissions while the previous generation drains. Each group tracks inherited members so it can discard completed resolutions without losing a replay accepted during drain.
- The publisher reads committed outbox heads concurrently with ordinary writes. Only recovery replaces the redb handle. Queue acceptance and the later removal of an outbox event are separate operations.

### From alert to notification

```mermaid
sequenceDiagram
  participant P as Prometheus
  participant A as api
  participant R as pipeline
  participant D as dispatch
  participant N as notify
  participant S as redb
  participant B as Publisher
  participant W as Queue
  P->>A: POST /api/v2/alerts
  A->>R: submit batch
  R->>D: plan routes and inhibition sources
  D-->>R: ordered targets and source keys
  R->>R: merge alert revisions in submission order
  R->>D: publish group and inhibition updates
  R-->>A: accepted
  A-->>P: 200
  Note over D: wait group_wait unless a firing member is already older
  D->>N: flush group
  N->>N: evaluate suppression and compare with history
  N->>S: commit snapshot and history together
  S-->>N: committed
  N-->>D: ok, drop resolved alerts
  B->>S: read pending group head
  B->>W: publish stored snapshot
  W-->>B: accepted
  B->>S: remove acknowledged event
  Note over D: repeat every group_interval
```

## Behavior

### Principles

1. **When in doubt, notify.** If a selector fails at runtime, it counts as "does not match". A failing silence silences nothing, a failing inhibition rule inhibits nothing, and a failing route leaves the alert eligible for later siblings or fallback.
2. **Reject mistakes early.** Syntax errors, unknown names and functions, invalid regular expressions and non-boolean expressions are reported when a configuration is loaded or a silence is created.
3. **A missing label equals an empty one**, as everywhere in Prometheus. `labels.team != "db"` is true for an alert without a `team` label. This also means that selectors never fail because a label is absent.
4. **Receivers should tolerate duplicate deliveries.** A crash between queue acceptance and outbox deletion may cause a replay with the same event ID. Alert ingestion remains volatile.

### Labels never change

Selectors see only labels. A routing plan stays valid for a fingerprint until the configuration changes. Silence matches are cached per team and fingerprint and refreshed by silence revision. Time windows and active inhibition sources are evaluated for each snapshot.

### State

| State | Where | After a restart |
|---|---|---|
| Silences | Store | Kept |
| Notification log | Store | Kept for deduplication until expiry |
| Notification outbox | Store | Pending events replay in order per group until acknowledged |
| Development queue | Memory | Accepted but unread copies can be lost |
| Alerts | Memory | Sent again by Prometheus, usually within about a minute |
| Groups and timers | Memory | Rebuilt as alerts arrive; older firing alerts can flush immediately |

### Single-instance durability

Silences, notification history and outbox entries belong to one data directory. Running multiple instances would require a separate plan for pending events, publisher ownership and duplicate handling. Losing the data volume can lose committed notifications.

### Common conventions

- All times are UTC. JSON uses RFC 3339 with millisecond precision. Input with any offset and precision is accepted and truncated to milliseconds.
- Durations in configuration, flags and `amtool` use the Prometheus format: one or more number and unit pairs from large to small, such as `1h30m`. The units are `y` (365d), `w`, `d`, `h`, `m`, `s` and `ms`, and a plain `0` is valid.
- Code that needs the current time takes a `Clock` (`fn now(&self) -> DateTime<Utc>`), so tests can control it. Timers use Tokio time, which tests can pause.
- Library modules return typed errors made with `thiserror`. They do not panic on input.
- Logs omit alert bodies. The development stream on stdout contains the same byte-limited snapshots as Kafka.

### Testing

See [observability and delivery audits](observability.md) for live routing previews, the current metrics and the proposed lifecycle events and end-to-end checks.

Pipeline tests in `src/pipeline/tests.rs` exercise private scheduling and reload controls. Integration tests use `tests/support/http.rs` for in-process requests and `tests/support/harness.rs` and `tests/support/process.rs` for real processes. End-to-end tests start the real server on a free port with a temporary data folder and a reader for the queue output, and cover:

- firing, grouping, repeat and resolved notifications
- silencing through the API, and inhibition
- restart without duplicate notification
- reload with a valid and an invalid file
- a request body as sent by Prometheus

#### Upstream comparison and performance benchmarks

Build the release binary and download the upstream
[Alertmanager v0.28.1 release](https://github.com/prometheus/alertmanager/releases/tag/v0.28.1)
for your platform. Extract it and pass the path to its `alertmanager` binary. The
harness uses the Python 3 standard library and binds only to loopback.

```sh
cargo build --release --bin alertmanager
python3 scripts/alertmanager_check.py compare --upstream /path/to/upstream/alertmanager
python3 scripts/alertmanager_check.py bench --upstream /path/to/upstream/alertmanager
```

The comparison exercises routing with `continue`, grouping, a silence,
same-cluster inhibition, repeat timing, and resolution. It checks what happens
when a source alert resolves and a previously inhibited alert starts notifying.
Each binary receives five distinct alerts and four resolution updates, in
three alert POSTs. The two configurations use their respective selector syntax.
The harness checks shared notification fields and timing windows and exits
nonzero on a mismatch. It checks that group keys remain stable within each
server because their text can depend on the respective routing syntax.

The benchmark defaults to 200 batches of 25 alerts with four concurrent
clients. Each batch forms a unique group. The harness verifies every member and reports POST latency and time to observed output, including a 100 ms group wait. Rust output is a complete JSON line on stdout. Go output is an HTTP webhook arriving at the local receiver. These are different endpoints for timing and do not compare end-to-end delivery performance.
The workload leaves `startsAt` unset so both servers timestamp alerts on receipt.
On macOS and Linux, the benchmark reports the server's resident memory (RSS)
at readiness and after delivery, plus its lifetime peak. These figures include
the server's warm-up and exclude the Python load generator and webhook receiver.
Each binary gets a short warm-up and runs in its own process with a fresh
data directory. Omit `--upstream` to benchmark the Rust binary alone. Set
`--batches`, `--batch-size`, and `--workers` to change the workload.
