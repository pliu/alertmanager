# Alertmanager in Rust: Overview

This project is a single-instance reimplementation of Prometheus Alertmanager. It receives alerts from Prometheus, groups them, suppresses those that are silenced, inhibited or outside their allowed time, and sends the rest to webhooks.

Every team evaluates each alert using its own [routing tree](team-routing.md). Routes, silences, inhibition rules and API filters use [CEL](https://cel.dev). The general file sets defaults and a fallback for unmatched alerts.

```yaml
# alertmanager.yml
teams_dir: teams
route:
  name: fallback
  receiver: default
  group_by: [alertname, cluster]
inhibit_rules:
  - name: critical-hides-warning
    selector: >-
      source.labels.severity == "critical" && target.labels.severity == "warning"
      && source.labels.cluster == target.labels.cluster
receivers:
  - name: default
    webhook_configs: [{ url: "http://hooks.internal/default" }]
```

Add the following tree in `teams/data/alertmanager.yml`.

```yaml
# teams/data/alertmanager.yml
route:
  name: data
  routes:
    - name: critical
      selector: labels.severity == "critical" && labels.team in ["db", "storage"]
      receiver: db-oncall
receivers:
  - name: db-oncall
    webhook_configs: [{ url: "http://hooks.internal/db" }]
```

## Scope

| Included | Not included |
|---|---|
| Alert ingestion compatible with Prometheus (`POST /api/v2/alerts`) | Label matchers in any form; they are rejected with an explanation |
| Routing tree, grouping, repeat and resolved notifications | Receivers other than webhook |
| Silences, inhibition, mute and active time intervals | Custom templates; a webhook always gets the standard version 4 JSON |
| Silences and notification log kept across restarts | Clustering, though the store is ready for it |
| HTTP API, `amtool` command-line tool, web UI | Authentication and TLS on the server; use a reverse proxy |

Clients that read or write silences or pass filters in matcher form do not work with this version. That includes the original `amtool`, the original UI and Grafana's silence editor. Prometheus only posts alerts, so it works unchanged.

## Modules

The project is one Cargo package (edition 2024) with a library and two binaries. Each module below is a Rust module in `src/`, except where noted.

| Module | Purpose |
|---|---|
| [selector](modules/selector.md) | Compiles and evaluates CEL expressions over labels |
| [alerts](modules/alerts.md) | Alert and label types, fingerprints, in-memory alert store |
| [config](modules/config.md) | Loads general and team files and validates time intervals |
| [store](modules/store.md) | Persists silences and notification records with merge rules |
| [silences](modules/silences.md) | Silence lifecycle and matching |
| [inhibition](modules/inhibition.md) | Decides whether one alert mutes another |
| [dispatch](modules/dispatch.md) | Routing tree, alert groups and their timers |
| [notify](modules/notify.md) | Muting, deduplication, webhook delivery and retries |
| [api](modules/api.md) | HTTP API |
| [ui](modules/ui.md) | Web UI, static files in `ui/` embedded in the server binary |
| [cli](modules/cli.md) | The `amtool` binary, `src/bin/amtool/main.rs` |
| [server](modules/server.md) | The `alertmanager` binary: startup, reload, shutdown, metrics |

Main dependencies:

| Crate | Used for |
|---|---|
| `tokio`, `axum`, `reqwest` (rustls) | Async runtime, HTTP server, HTTP client |
| `cel` 0.16, `regex`, `lru` | CEL parsing and evaluation, cached regular expressions |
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
  API --> S[silences]
  R --> D[dispatch]
  D --> N[notify]
  N --> M[suppression]
  API --> M
  M --> I[inhibition]
  M --> S
  N --> ST[store]
  S --> ST
  N --> W[Webhooks]
```

- `selector` is used by `config`, `silences`, `inhibition`, `dispatch` and `api`. Both `selector` and `alerts` use the CEL label map from `labels`.
- `config` produces one immutable `Config`. `pipeline` builds the configuration-dependent parts from it, including the routing trees, inhibitor, dispatcher and notifier. Together they are called the **pipeline**. A reload replaces the whole pipeline.
- The alert store, the state store and silences live for the whole process and survive reloads.
- The pipeline computes route matches once per fingerprint. Its `ingest` function writes to the alert store, then the inhibitor, then the dispatcher.

### From alert to notification

```mermaid
sequenceDiagram
  participant P as Prometheus
  participant A as api
  participant D as dispatch
  participant N as notify
  participant W as Webhook
  P->>A: POST /api/v2/alerts
  A->>D: insert into matching groups
  A-->>P: 200
  Note over D: wait group_wait unless a firing member is already older
  D->>N: flush group
  N->>N: drop muted, compare with log
  N->>W: POST JSON
  W-->>N: 2xx
  N->>N: record notification
  N-->>D: ok, drop resolved alerts
  Note over D: repeat every group_interval
```

## Behavior

### Principles

1. **When in doubt, notify.** If a selector fails at runtime, it counts as "does not match". A failing silence silences nothing, a failing inhibition rule inhibits nothing, and a failing route passes the alert to its parent's receiver.
2. **Reject mistakes early.** Syntax errors, unknown names and functions, invalid regular expressions and non-boolean expressions are reported when a configuration is loaded or a silence is created.
3. **A missing label equals an empty one**, as everywhere in Prometheus. `labels.team != "db"` is true for an alert without a `team` label. This also means that selectors never fail because a label is absent.
4. **Receivers should tolerate duplicate deliveries.** A crash after webhook acceptance but before recording success may cause a repeat. Alerts and pending deliveries are in memory and need a sender refresh after restart.

### Labels never change

A selector sees only labels, and labels are an alert's identity. An alert's route and the silences that match it are therefore fixed for its lifetime, so both can be cached by fingerprint. Only time and the arrival of new silences or source alerts can change whether an alert is muted.

### State

| State | Where | After a restart |
|---|---|---|
| Silences | Store | Kept |
| Notification log | Store | Kept, so known alerts do not notify again |
| Alerts | Memory | Sent again by Prometheus, usually within about a minute |
| Groups and timers | Memory | Rebuilt as alerts arrive; older firing alerts can flush immediately |

### Ready for clustering

Only the store would be shared between instances. Its records are whole values with an update time and a deterministic merge rule, so instances can exchange them in any order and more than once. Local writes apply the same merge rules, including both records in a silence replacement. A later clustering layer can wrap the store and forward records. This version contains no network code, peer settings or leader logic for it.

### Common conventions

- All times are UTC. JSON uses RFC 3339 with millisecond precision. Input with any offset and precision is accepted and truncated to milliseconds.
- Durations in configuration, flags and `amtool` use the Prometheus format: one or more number and unit pairs from large to small, such as `1h30m`. The units are `y` (365d), `w`, `d`, `h`, `m`, `s` and `ms`, and a plain `0` is valid.
- Code that needs the current time takes a `Clock` (`fn now(&self) -> DateTime<Utc>`), so tests can control it. Timers use Tokio time, which tests can pause.
- Library modules return typed errors made with `thiserror`. They do not panic on input.
- Logs never contain webhook URLs, credentials or full request bodies.

### Testing

See [observability and delivery audits](observability.md) for live routing previews, the current metrics and the proposed lifecycle events and end-to-end checks.

Each module has unit tests for the rules and edge cases in its document. End-to-end tests start the real server on a free port with a temporary data folder and a local webhook receiver, and cover:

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
The harness checks webhook contents and timing windows and exits
nonzero on a mismatch. It checks that group keys remain stable within each
server because their text can depend on the respective routing syntax.

The benchmark defaults to 200 batches of 25 alerts with four concurrent
clients. Each batch forms a unique group and must arrive at the local webhook
receiver with every alert present. It uses a 100 ms group wait and reports alerts
per second and p50, p95, and p99 latency for both the alert POST and webhook
arrival. Webhook measurements include the group wait, local HTTP, and receiver overhead.
The workload leaves `startsAt` unset so both servers timestamp alerts on receipt.
On macOS and Linux, the benchmark reports the server's resident memory (RSS)
at readiness and after delivery, plus its lifetime peak. These figures include
the server's warm-up and exclude the Python load generator and webhook receiver.
Each binary gets a short warm-up and runs in its own process with a fresh
data directory. Omit `--upstream` to benchmark the Rust binary alone. Set
`--batches`, `--batch-size`, and `--workers` to change the workload.
