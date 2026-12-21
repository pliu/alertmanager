# Server

## Responsibility

The `alertmanager` binary. It reads flags, connects all modules, and handles ingestion, reload, periodic work, shutdown, logs and metrics.

## Interface

| Flag | Default | Meaning |
|---|---|---|
| `--config-file` | `alertmanager.yml` | Configuration file |
| `--notification-queue-capacity` | `1024` | Positive event capacity of the in-memory queue writing JSON lines to stdout |
| `--kafka-brokers` | unset | Comma-separated plaintext Kafka brokers. Selects Kafka and conflicts with explicit `--notification-queue-capacity` |
| `--kafka-topic` | `alertmanager.notifications` | Existing topic. Requires `--kafka-brokers` |
| `--data-dir` | `data` | Folder for the store |
| `--retention` | `120h` | Positive retention for expired silences and minimum retention for notification history. Each history write also covers twice the longer of the group and repeat intervals. |
| `--listen-address` | `0.0.0.0:9093` | Address and port |
| `--auth-proxy` | off | Trust the authenticating proxy on a loopback listener and mount the UI and API at the external URL path |
| `--external-url` | `http://<hostname>:<port>` | Address of this server in notifications |
| `--log-level` | `info` | `debug`, `info`, `warn` or `error` |
| `--log-format` | `text` | `text` or `json` |
| `--version` | | Print the version and exit |

| Path | Purpose |
|---|---|
| `/`, `/ui/*` | [UI](ui.md) |
| `/api/v2/*` | [API](api.md) |
| `GET /-/healthy` | 200 while the process runs |
| `GET /-/ready` | 200 after startup, 503 during shutdown |
| `GET /metrics` | Metrics in Prometheus text format |

### Authentication

The [kind chart](../../deploy/kind/README.md) uses [OAuth2 Proxy](https://oauth2-proxy.github.io/oauth2-proxy/configuration/overview/) for OIDC login against Dex. Only the proxy listens on the pod network. Start Rust with `--auth-proxy --listen-address=127.0.0.1:9094` and set `--external-url` to the public URL, including its path. Preserve that path when forwarding. The proxy must remove client identity headers, supply a single verified `X-Forwarded-Email` and pass group names in `X-Forwarded-Groups` separated by commas. Only use group names without commas. Trust every process that can reach this loopback socket. Terminate TLS and use secure cookies outside local development.

The server applies [team permissions](../team-routing.md#team-permissions) when creating, editing or ending silences. Alerts, groups, silences and configuration are publicly readable. Ingestion and routing dry runs also require no login. Protect ingestion with network controls if clients are untrusted. Health probes remain open. For a non-root mount, the unprefixed `/metrics` is for internal scrapers. The prefixed metrics endpoint requires admin rights. In standalone mode, activating any owner or admin groups makes anonymous scrapes return 401.

Without `--auth-proxy`, forwarded identities are ignored. Standalone development with no configured group lists permits unrestricted access. Declaring any group list, including an empty one, disables unrestricted access to protected operations. Public queries continue to work. With group lists configured, silence changes require a configured proxy.

```rust
pub struct App {
    pub started_at: DateTime<Utc>,
    /* runtime, maintenance and publication tasks */
}
pub struct Pipeline {
    pub config: Arc<Config>,
    /* dispatcher, suppression, cached routes */
}
impl Pipeline {
    pub fn groups(&self) -> Vec<GroupView>;
    pub fn group_count(&self) -> usize;
    pub fn is_draining(&self) -> bool;
}
impl App {
    pub fn alerts(&self) -> &AlertStore;
    pub fn store(&self) -> &dyn StateStore;
    pub fn silences(&self) -> &Silences;
    pub fn now(&self) -> DateTime<Utc>;
    /// The publication lock is released before returning the snapshot.
    pub async fn active_pipeline(&self) -> Arc<Pipeline>;
    /// Alerts as received. The API has validated them and applied the default times.
    pub async fn ingest(&self, alerts: Vec<Alert>) -> Result<(), IngestError>;
    pub async fn reload(&self) -> Result<ReloadReport, ReloadError>;
    pub async fn shutdown(&self);
}
```

## Interactions

Import `App`, `Pipeline`, `IngestError` and `ReloadError` from `alertmanager::pipeline`. This module owns the live configuration. `server` mounts the HTTP handlers. `pipeline/snapshot.rs` computes alert counts for `metrics` against one configuration and observation time. The handlers use read-only group snapshots. Only the runtime can stop a live dispatcher.

## Behavior

### Startup

1. Read the flags and set up logs.
2. Load the configuration. If it is invalid, log every problem and exit with code 1.
3. Open the store. If this fails, log the reason and exit with code 1.
4. Build the pipeline, start the periodic work, and start listening. If the port is not available, exit with code 1.

### Ingestion

`pipeline/lifecycle.rs` owns the active and staged pipelines. Its lifecycle lock serializes reload and shutdown. `pipeline/maintenance.rs` runs periodic cleanup through dispatch’s index cleanup operation. `pipeline/ingestion.rs` registers requests in FIFO order, asks the alert store to merge each batch and publishes the latest revision of each fingerprint to dispatch. Each request pins the incoming pipeline with a shared generation lock and records the batch time before releasing registration. Timestamp defaults, firing and resolved counters, and merges all use this time. Registration ends as soon as the request has queued for publication. Up to eight batches can prepare routing plans concurrently, including batches waiting to publish. A later batch can finish evaluating its selectors first, but it must wait its turn to publish. Cancelling a request releases its place.

Ingestion does not read notification history or wait for store transactions. The publication lock keeps snapshots consistent while the pipeline stores the latest revision per fingerprint, applies precomputed inhibition source keys, updates the route cache and dispatches the batch.

Reload takes the generation lock exclusively for staging and activation. This keeps each batch on the same configuration from timestamp defaults through publication. New submissions during the old dispatcher's drain use the staged pipeline. Garbage collection and shutdown also take the exclusive lock. Persistent purge uses the store writer independently.

### Reload

The server polls the general file and discovered team files once per second on a blocking worker. When their contents, names or read errors change, it waits 200 ms and checks again. Two matching reads trigger a reload of those exact bytes. The server processes one reload at a time. Related edits that take longer than this to publish can trigger separate reloads. Deploy a complete directory atomically where possible.

Only a fully clean load sets the success gauge and advances the success timestamp. A partial reload exposes the activated [team report](../team-routing.md#reload-and-recovery). Invalid configurations leave the old pipeline active until files change again. Routing worker failures also preserve the active pipeline and trigger a retry. Shutdown leaves validation gauges and the previous rejection report unchanged.

```mermaid
sequenceDiagram
  participant R as reload
  participant O as Old pipeline
  participant N as New pipeline
  R->>R: load and check file
  R->>N: build
  R->>N: seed groups without timers
  R->>O: stop starting group flushes
  R->>N: switch ingestion and API reads to staged groups
  par During drain
    O-->>R: finish local decisions within 5 s and return pending members and deadlines
  and
    N->>N: accept and merge alert updates
  end
  R->>N: reconcile inherited revisions and start timers
```

- Validate the configuration and stage the replacement groups before the old pipeline stops. A rejected reload leaves the active pipeline in place. Generations share the alert store, durable store and outbox publisher. Each generation owns its dispatcher, routes, groups, inhibitor and notifier. The notifier uses that generation’s notification size budget. A slow queue does not delay reload.
- The replacement reroutes the latest firing revision of each alert. It also restores ended members on their original group keys if those keys still exist. A newer firing on another branch cannot erase a pending resolution.
- For the same group, even after a receiver map edit, the dispatcher preserves the running interval deadline when the interval is unchanged. An interval edit takes the earlier of the saved deadline and one new interval from activation. During the initial wait it takes the earlier of the saved and fresh deadlines. Repeated reloads cannot indefinitely delay the first delivery.
- Preflight uses one timestamp to classify alerts across all groups and route the replacements. Preflight and handoff count an ended alert only in groups that still hold it. A grace interruption makes the group due immediately. Accepted events keep their original routing and membership. The inhibitor only receives live sources.
- During drain, incoming requests use the replacement's defaults, routes and inhibition rules. The HTTP API shows these changes immediately. The Rust `App::active_pipeline()` accessor still returns the active delivery pipeline until activation.
- Ingestion writes directly into the replacement groups. There is no separate reload queue or fingerprint budget.
- Each replacement group keeps its latest revision per fingerprint. After drain, it drops inherited resolutions that the old pipeline finished. Only resolutions restored to their original branch can be discarded this way. If a rerouted firing expires during drain, the notifier checks its new group’s durable history before deciding whether it owes a resolution. Submissions added during drain survive this check even when a replay reuses an older revision. New group timers start once the old dispatcher has stopped. The publisher can continue sending earlier committed events throughout the handoff.
- Shutdown during drain prevents activation. Alerts accepted during handoff are volatile, like other in-memory alerts.
- Flags cannot be reloaded.

### Periodic work

| Every | Work |
|---|---|
| 1 minute | Remove resolved alerts from the alert store and the inhibitor; clean the silence cache |
| 15 minutes | Purge the store; log an error if it fails and try again next time |

### Shutdown

On `SIGTERM` or `SIGINT`, the server reports "not ready" and refuses new alerts with 503. It then stops accepting connections, stops the dispatcher with 5 seconds of grace, gives the outbox publisher up to five more seconds to finish pending work, then allows the stdout writer up to five seconds to drain when using the development queue. Unacknowledged entries remain on disk. An output error initiates graceful shutdown and returns a failure exit code. Closing the stream during shutdown still allows in-flight HTTP requests to finish within their grace period. Output drain timeouts are fatal. Even during graceful shutdown, an output error or drain timeout can lose events already acknowledged by the in-memory queue. A second signal exits immediately with code 1. Pending groups are not flushed early, because Prometheus sends the alerts again after the restart.

### Logs

Logs go to standard error. A selector error at runtime is logged as a warning with the kind and the route ID, silence ID or rule name, at most once per minute for each of them.

### Metrics

`pipeline/snapshot.rs` takes the team roster, alert matches, inhibition sources and group count from the incoming pipeline. During a reload, this is the staged replacement even while old flushes drain. Alert suppression and silence counts use the same silence snapshot and timestamp. The overall silence counts include removed teams until retention expires. Only configured teams and the shared fallback have per-team gauges. Queue statistics and cumulative counters advance independently.

Each `App` owns its registry and selector diagnostics. Reloads reuse both. See [auditing alert grouping and delivery](../observability.md#current-signals) for counting rules, examples and dashboard migration.

| Metric | Type | Labels |
|---|---|---|
| `alertmanager_alerts` | Gauge | `state`: `active`, `suppressed` |
| `alertmanager_alerts_received_total` | Counter | `status`: `firing`, `resolved` |
| `alertmanager_alerts_invalid_total` | Counter | |
| `alertmanager_alert_batches_rejected_total` | Counter | `reason` = `body`, `routing`, `shutdown` |
| `alertmanager_team_silences` | Gauge | `team` (configured team or `shared`), `state` (pending, active or expired) |
| `alertmanager_silences` | Gauge | `state`: `pending`, `active`, `expired` |
| `alertmanager_dispatcher_aggregation_groups` | Gauge | |
| `alertmanager_group_size` | Histogram | Members at flush start |
| `alertmanager_group_flushes_total` | Counter | `outcome` = `firing`, `resolved`, `history_only`, `suppressed`, `skipped`, `failed`, `timeout`, `interrupted` |
| `alertmanager_notifications_total` | Counter | `team`, `node` |
| `alertmanager_notifications_acknowledged_total` | Counter | `team`, `node` |
| `alertmanager_notifications_failed_total` | Counter | `team`, `node` |
| `alertmanager_notifications_truncated_total` | Counter | `team`, `node` |
| `alertmanager_notification_alerts_truncated_total` | Counter | `team`, `node` |
| `alertmanager_notifications_too_large_total` | Counter | `team`, `node` |
| `alertmanager_notification_latency_seconds` | Histogram | |
| `alertmanager_outbox_pending` | Gauge | |
| `alertmanager_outbox_oldest_age_seconds` | Gauge | |
| `alertmanager_outbox_retries_total` | Counter | |
| `alertmanager_outbox_storage_failures_total` | Counter | |
| `alertmanager_selector_errors_total` | Counter | `kind`: `route`, `silence`, `inhibit_rule` |
| `alertmanager_config_reload_preflight_duration_seconds` | Histogram | |
| `alertmanager_config_last_reload_successful` | Gauge | |
| `alertmanager_config_last_reload_success_timestamp_seconds` | Gauge | |
| `alertmanager_build_info` | Gauge, always 1 | `version`, `revision` |

Gauges for alerts, silences and groups are computed when metrics are requested. `notifications_total` counts publish calls. `notifications_acknowledged_total` counts successful queue handoffs. `notifications_failed_total` counts errors and cancellations. Its subset `notifications_too_large_total` counts each attempt rejected for size, including retries. Latency measures the publish call. External delivery and local history writes are separate from queue acknowledgement.
