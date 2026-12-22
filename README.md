# Alertmanager in Rust

This single-instance server accepts Prometheus alerts, routes and groups them, applies silences and inhibition, and publishes immutable notifications to a queue. It includes an embedded web UI and a matching `amtool` CLI.

Routes, inhibition rules, silences and filters use [CEL](https://cel.dev) expressions. Convert matcher-based configurations and use the bundled CLI for silences. The [kind deployment](deploy/kind/README.md) uses Dex and OAuth2 Proxy for login. Rust enforces [team permissions](docs/team-routing.md#team-permissions). The standalone example has no login or restrictions. Keep it on a trusted network.

## Run locally

Use a current stable Rust toolchain (Rust 1.95 or newer) and a C compiler for native dependencies. The build embeds the UI without a Node build step.

```sh
cargo build --release --locked --bins
target/release/amtool check-config examples/alertmanager.yml
target/release/alertmanager --config-file examples/alertmanager.yml \
  --listen-address=127.0.0.1:9093 --data-dir data
```

For a server-only build, use `cargo build --locked --release --no-default-features --bin alertmanager`. This skips the Kubernetes client, MCP SDK and tools’ HTTP client. Each tool has a feature matching its binary name. For example, `cargo build --locked --no-default-features --features alertmanager-mcp --bin alertmanager-mcp` builds the MCP server without the Kubernetes client. The default build includes all six binaries.

In another terminal, send an alert and open [the UI](http://127.0.0.1:9093/).

```sh
curl --fail -H 'Content-Type: application/json' \
  -d '[{"labels":{"alertname":"ApiDown","severity":"warning","cluster":"demo"}}]' \
  http://127.0.0.1:9093/api/v2/alerts
target/release/amtool --url http://127.0.0.1:9093 alert query
```

The [example](examples/alertmanager.yml) publishes an unmatched alert after 30 seconds with `receivers: {slack: "#triage"}`. A critical checkout alert produces three events. The payments checkout event carries both Slack and PagerDuty destinations. The other two events each carry `{slack: "#incidents"}`.

## Local kind cluster

Run `make kind_create` for a separate [kind deployment](deploy/kind/README.md) based on `pliu/k8s-base`. Open [Rust Alertmanager](http://127.0.0.1:8081/alertmanager/) and [Prometheus](http://127.0.0.1:8081/prometheus/). The `config-sync` sidecar watches a general ConfigMap and one ConfigMap per team. Run `make kind_test` to check team updates without a restart and verify a Prometheus alert reaches Kafka.

The [Canary tab](http://127.0.0.1:8081/alertmanager/#/canary) shows a [continuous delivery check](deploy/kind/README.md#continuous-delivery-check). A separate process sends alerts directly to Alertmanager and verifies basic delivery, grouping, deduplication, multi-team routing and partial resolution in Kafka. On Alerts, choose **Show synthetic** to include these alerts and their counts.

The separate [MCP server](docs/modules/mcp.md) lets agents query cached alerts, groups, silences, routing metadata, status and canary results over Streamable HTTP at `http://127.0.0.1:8081/alertmanager/mcp`. Only the background poller contacts upstream services.

## Load-test alert grouping and routing

Run `load-test` to preview 100,000 synthetic alerts against a development server. The default URL is `http://127.0.0.1:9093`. For kind, include the path prefix.

```sh
cargo build --locked --bin load-test
target/debug/load-test --url http://127.0.0.1:8081/alertmanager/
```

The preview uses the server's [dry-run endpoint](docs/modules/api.md#previewing-alerts). It counts distinct group keys across batches without creating alerts. With the example routes, each set of four instances shares an alert name and cluster.

| Service | Severity | Matching nodes |
|---|---|---|
| checkout | warning | payments/checkout |
| checkout | critical | payments/checkout, payments/critical-checkout, platform/critical |
| search | critical | platform/critical |
| search | warning | shared/fallback |

Five alert names across five clusters produce 25 groups per node, or 100 groups in total. The default workload puts 2,000 alerts in each checkout and platform group and 1,000 in each critical-checkout and fallback group. Increase `--clusters` to spread alerts over more groups or increase `--count` to put more instances in each group.

**Use `--send` only on a development server.** This ingests real alerts and can publish notifications to the configured queue. Run the following command to populate the UI for 15 minutes.

```sh
target/debug/load-test --url http://127.0.0.1:8081/alertmanager/ --send \
  --count 100000 --clusters 5 --batch-size 100 --interval 100ms --ttl 15m
```

Open the printed link to see just this run, or enable **Show synthetic** on Alerts, Teams or Routing. Each run gets a new `load_test` UUID. Repeat the command with `--run-id <uuid>` and the same workload settings to refresh the same alerts. Each batch expires automatically after its own TTL.

Requests run sequentially. The reported alerts per second include the pause between batches. HTTP latency excludes that pause and measures the request through receipt of the response body. Neither metric measures notification delivery.

### High group cardinality

Use `--groups` to vary the number of groups while keeping 100,000 distinct alerts. The preview checks the requested count against the server's actual routing predictions and exits with an error on a mismatch.

```sh
am=http://127.0.0.1:8081/alertmanager/
target/debug/load-test --url "$am" --groups 10000
target/debug/load-test --url "$am" --groups 100000
```

The target must be a multiple of four up to `--count`. Each combination of alert name and cluster creates four route-specific groups with the example configuration. Use either `--groups` or `--clusters`. Adding `--send` ingests the generated alerts directly. At 100,000 groups, the example routes can publish 100,000 separate firing notifications.

### Refresh and memory recovery

This kind example sends three passes of the same 100,000 alerts, with round starts 30 seconds apart. Each pass extends expiration. It then checks that the run has no firing alerts left and reports Alertmanager memory usage.

```sh
target/debug/load-test --url http://127.0.0.1:8081/alertmanager/ --send \
  --rounds 3 --refresh-interval 30s --ttl 2m \
  --recovery http://127.0.0.1:8081/prometheus/ --settle 6m
```

- `--rounds` includes the initial pass. With multiple rounds the default inter-batch pause is zero to fit the refresh period. Use `--interval` to set a pause explicitly. The TTL must exceed the refresh interval. The test stops if a round overruns the next scheduled start.
- `--recovery` also works for one live pass. It reads the kind Alertmanager container's `container_memory_rss` from Prometheus before sending and after the final expiration plus the settling period. It reports baseline, sampled peak, last sample before final expiry and settled RSS in MiB. A restart, stale data or missing samples invalidate the comparison.
- Allow time for the 15-second scrapes, one-minute cleanup cycle and group timers. The default six-minute settling period covers the example five-minute group interval. Start with a quiet cluster and keep UI and MCP traffic consistent across runs. The samples include other work in the same container and can miss brief peaks.

## Notification queue

**This build stops at queue publication.** The server makes no webhook requests. External consumers interpret the receiver map, manage credentials and handle delivery retries. The server and `amtool check-config` reject top-level receiver lists, singular `receiver` references, `webhook_configs` and `global.max_concurrent_webhooks`.

By default, the binary writes one JSON event per line to stdout and logs to stderr. Pipe stdout to a consumer or inspect a subset locally. Treat this stream as sensitive because it contains alert labels, annotations and URLs.

```sh
target/release/alertmanager --config-file examples/alertmanager.yml \
  --listen-address=127.0.0.1:9093 --data-dir data \
  --notification-queue-capacity 1024 | jq -c '{epoch, sequence, team, node, groupKey, receivers, status}'
```

[Notification event version 4](docs/modules/notify.md#event-version-4) stores shared labels and annotations once. Consumers merge `commonLabels` and `commonAnnotations` with each alert's `labels` and `annotations` to recover each included alert.

Set `global.max_notification_bytes` in the general file to limit the JSON value of each new notification. The default is 15,000,000 bytes. Kafka also reserves space for the record key and framing within its 16 MiB producer request limit. Large groups still produce one event. Use `status`, `firingCount` and `resolvedCount` for group state, and check `truncatedAlerts` for omitted details. The [firing groups API](docs/modules/api.md#querying-firing-groups) returns current members without truncation.

A group commits its notification and deduplication history together in a redb **transactional outbox**. A process-wide publisher sends pending events in order per `groupKey`. If publication fails, it retries the same snapshot and `(epoch, sequence)` pair with backoff. It removes the event only after queue acknowledgement. A restart resumes pending work even if the route has since been removed.

Delivery to the queue is **at least once** after the local commit, assuming the data directory survives and the queue eventually accepts the event. Process each group in order and remember the highest successfully processed `sequence` per `(epoch, groupKey)`. Groups can publish out of order relative to each other. The built-in development queue acknowledges admission to memory and holds up to 1,024 events by default. A crash, stdout error or shutdown drain timeout can lose an accepted event before it reaches stdout. See the [queue contract](docs/modules/notify.md) for details.

To publish through Confluent’s native Rust producer to a pre-created topic on Kafka 4.0 or later, supply `--kafka-brokers`. This selects [Kafka](docs/modules/notify.md#kafka) and disables the stdout queue. The server waits for broker acknowledgement before removing each event from the outbox.

```sh
target/release/alertmanager --config-file examples/alertmanager.yml \
  --kafka-brokers broker:9092 --kafka-topic alertmanager.notifications
```

## Team configuration

Every deployment requires a general file with `teams_dir` and at least one team. Operators own the fallback route, timing defaults, limits, inhibition and time intervals. Each silence belongs to one team or to the general fallback (`shared`). Add `teams/<team>/alertmanager.yml` for each team. See [payments](examples/teams/payments/alertmanager.yml) and [platform](examples/teams/platform/alertmanager.yml).

Team roots supply timing and grouping defaults only. Declare `receivers` on individual branches or on the general fallback. A team root with a `receivers` field fails validation.

Give every route a `name`, including the general fallback and each team root. Names must be unique within a tree. Different teams can reuse a name. Avoid slashes, control characters and surrounding whitespace. A group is identified by its team, node name and grouping labels. Editing a selector or moving a node within its team preserves history for matching groups. Renaming a delivery node changes its keys and can repeat firing notifications.

Use the **Team** selector or desktop sidebar to scope Alerts, Silences and Status. Switch between **Alert groups** and **Individual alerts** to inspect routing and suppression across teams. The selected team stays in the URL. Choose **General fallback** for unmatched groups and general settings.

On Alerts, select a team and leave **Routing node** set to **All nodes** to see groups across its entire tree. Selecting a node shows only groups it delivers directly, excluding its children. Changing teams resets the node selection. CEL and suppression filters still apply.

Group badges come from the `severity` label on the alerts currently shown. The sender usually sets it in a Prometheus rule. The UI colors `critical` red and `warning` amber. Routing rules can match the label and leave its value unchanged.

The server evaluates all trees. The general fallback runs only when no team matches. Each node owns an optional `receivers` map of strings to strings. The queue gets one event per due group with that node’s exact map. Consumers can act on their own key.

```yaml
- name: checkout
  selector: 'labels.service == "checkout"'
  receivers: {slack: "#payments-on-call", pagerduty: payments}
  routes:
    - name: slow-checkout
      selector: 'labels.alertname == "HighLatency"'
      receivers: {slack: "#latency"}
```

A `HighLatency` match on `slow-checkout` carries only `slack: "#latency"`. Receiver maps never inherit or merge. Omitting `receivers` or writing `receivers: {}` still produces an event with an empty map. Grouping and timing settings still inherit. Keep secrets out of maps because the API, UI and queue expose their values. Trust all team authors or enforce destination permissions in the consumers.

```sh
target/release/amtool config routes test --config-file examples/alertmanager.yml service=checkout severity=critical
target/release/amtool config routes test --config-file examples/alertmanager.yml service=search severity=warning
```

The offline command shows matching nodes, receivers, grouping labels, group keys and route IDs. Use `--output json` to compare a local prediction with the [dry-run API](docs/modules/api.md#previewing-alerts). For example, this command tests the same labels as the HTTP request below.

```sh
target/release/amtool --output json config routes test --config-file examples/alertmanager.yml \
  alertname=ApiDown cluster=prod service=checkout severity=critical
```

### Preview alerts against the running server

Send the same JSON array to `POST /api/v2/alerts/dry-run` that you would send to `POST /api/v2/alerts`. Use an array even for a single alert. Only `labels` is required per alert.

```sh
curl -sS -H 'Content-Type: application/json' \
  -d '[{"labels":{"alertname":"ApiDown","cluster":"prod","service":"checkout","severity":"critical"}}]' \
  http://127.0.0.1:9093/api/v2/alerts/dry-run
```

The response is an array of previews in input order. With the example configuration, this alert matches `payments/checkout`, `payments/critical-checkout` and `platform/critical`. The last two groups both specify `#incidents` and have different `groupKey` values. Compare keys across results to check whether alerts would group together. Check `selectorErrors` for routes that failed to evaluate.

A preview uses the configuration currently receiving alerts. It creates no alerts or groups and sends no notifications. See the [API contract](docs/modules/api.md#previewing-alerts) for the response and [observability guide](docs/observability.md) for delivery checks and proposed audit tooling.

### Team silences

Choose a team when creating a silence. A matching silence suppresses notifications on every node in that team, including nodes added later. Other teams can still notify for the same alert, even when they use identical destinations. Use `shared` to silence the general fallback. Inhibition remains global.

```sh
amtool silence add --team payments 'labels.service == "checkout"' --comment "Upgrade" --duration 2h
amtool silence query --team payments
amtool alert query --team payments --silenced
```

The owner comes from routing, independently of any `team` label on the alert. The server rejects new silences for unknown teams. Removing a team leaves its silences visible until normal retention removes them. Restoring that team ID reactivates any applicable silence still within its time window. Anyone who can reach the server can view alerts, groups, silences and configuration. With `--auth-proxy`, managing silences requires a signed-in owner or administrator.

### Switching from a single file

1. Keep the old binary and configuration for rollback. Put grouping defaults and the fallback in the general `route`. Move its child branches into team files under `route.routes`. Review any former sibling stopping rules across teams, since `continue` only affects siblings in the same tree.
2. Replace named receiver references with a `receivers` map on each node that needs destinations, including any child that previously inherited them. Move credentials to external consumers.
3. Validate the full directory with `amtool check-config` and probe representative labels. Deploy the binary and complete tree together. Changing route IDs can trigger repeat notifications for active incidents. To roll back the switch, restore the prior binary and files together. Rollback can also repeat notifications.
4. For subsequent edits, publish related files together using an atomic directory switch where possible. A partial reload can retain a broken team's prior declaration in memory. Repair the files and validate again before restarting. See the [routing and recovery guide](docs/team-routing.md) for removal and shared dependency rules.

## Operations

- Use `GET /-/ready` for readiness and `GET /metrics` for Prometheus. Alertmanager checks the general and team files once a second. It reloads changes that remain stable for a second read 200 ms later. Protect write access to those files. In standalone mode, declaring any group list disables unauthenticated metrics as well as silence changes. The kind chart provides a separate internal scrape path. There is no HTTP or signal reload command.
- Check the Status page or `GET /api/v2/status` for the active team report in `config.teams` and the latest rejection in `config.rejectedReloadErrors`. Partial or rejected reloads set `alertmanager_config_last_reload_successful` to 0. Fix or revert the files to trigger another attempt.
- A firing alert older than `group_wait` triggers an immediate first flush, even if it joins a waiting group. Reload preserves the running `group_interval` for unchanged groups. An interrupted flush gets an immediate check. During reload, alert submissions and reads use the validated replacement configuration while the old dispatcher finishes local flushes with up to five seconds of grace. Queue acknowledgement is independent of this handoff. Alerts go directly into the replacement groups. Their timers start after the handoff and time already spent waiting counts toward `group_wait`.
- Only the end time and comment of an active or pending silence can be edited. Use **Copy to new silence** to change its team, selector, start or creator. The original remains in effect until it ends or you expire it. Edits to expired silences return HTTP 409. The UI and CLI send `expectedUpdatedAt` to detect concurrent edits. API clients can do the same with the last `updatedAt` value.
- Before upgrading, remove `global.max_groups` and `global.max_reload_buffer_alerts`. Both are rejected as unknown settings. There is no hard limit on live groups. Monitor `alertmanager_dispatcher_aggregation_groups` and process memory, especially if many teams group by all labels.
- Ingestion publishes alerts to memory without consulting notification history. A replayed resolution can briefly recreate a group. At flush time the notifier uses durable history to decide whether that group still owes a resolution.
- With no `endsAt`, the server uses the batch registration time plus `global.resolve_timeout`. It uses the same time to classify and merge refreshes, even if another batch delays publication. Refreshes can extend an explicit deadline but cannot shorten it while the alert is firing. To resolve a firing alert immediately, send an end time between its start and the current time, inclusive. An earlier end time is treated as a replay from a previous firing. This also applies when the server inferred the current start time. Once resolved, older resolutions and unchanged replays leave pending group members untouched.
- Each event counts all eligible members. The byte budget can omit individual details. Monitor `alertmanager_notifications_truncated_total` and `alertmanager_notification_alerts_truncated_total` for omissions and `alertmanager_notifications_too_large_total` for queue size rejections.
- Silences, notification history and pending events live in `data/state.redb`. When writing notification history, the server uses the greater of `--retention` and twice the longer of `group_interval` and `repeat_interval`. A group that still observes a known firing renews history when needed to cover its next check without resetting the repeat timer. Expired history stops affecting delivery decisions at its deadline, even before the next disk cleanup. Use one process per data directory. Reopening the current file preserves its epoch and sequence even when the outbox is empty.
- Backups are manual. Stop the server and copy `state.redb` along with the configuration and referenced files. **Restoring an older copy rolls back the sequence within the same epoch.** If notifications were published after the backup, consumers may skip new events with reused identities. Coordinate recovery with consumers before restarting from an older file.
- HTTP 200 from `POST /api/v2/alerts` confirms acceptance in memory. A crash can lose alerts before the outbox commit, including those received during reload. Follow the [Alertmanager client guidance](https://github.com/prometheus/alertmanager/blob/main/docs/alerts_api.md#expectations-from-clients) by refreshing firing alerts regularly and resending resolutions for up to five minutes.
- See the [metrics guide](docs/observability.md#current-signals) for rejected batches, group sizes, flush outcomes, queue retries and reload timing. [Update existing dashboards](docs/observability.md#updating-dashboards) for the removed queue integration label and the new failure counter.
- Pending entries never expire. Monitor `alertmanager_outbox_pending`, `alertmanager_outbox_oldest_age_seconds`, `alertmanager_group_flushes_total{outcome=~"failed|timeout"}` and free disk space. A full disk can prevent new commits. Protect the data directory because it now holds complete notification payloads.
- The server requires `state.redb` format 6. It rejects other versions without migrating or replacing them. Drain the old outbox before switching to a fresh data directory. A new database starts with a new epoch, sequence 1 for the first event, and no silences, queued events or notification history. Active alerts may notify again and resolutions for earlier firings may be skipped.
- Publication history is per `groupKey`. Editing the map leaves the timer and history intact. The next scheduled publication uses the new map, even if it is a resolution. Previously accepted events keep their original map. Resolutions qualify only for firings previously committed to the outbox. Removing and reusing a route can resume deduplication until history expires.

## Verification

For a fast local Rust test run, use `make test` with Python 3. It builds all targets once and runs up to three test binaries concurrently. The server tests use loopback sockets and temporary data directories. To run a single suite, use a command such as `cargo test --locked --test end_to_end`.

Run the following checks to match CI's formatting, lint, Rust and UI test steps.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
node --test tests/ui/*.test.mjs
```

For browser checks, build the release binaries above and use Node 24 or later with Playwright Chromium.

```sh
browser=$(mktemp -d)
npm install --prefix "$browser" --no-save playwright@1.62.1
"$browser/node_modules/.bin/playwright" install chromium
NODE_PATH="$browser/node_modules" node scripts/ui_check.cjs
```

See the [architecture overview](docs/architecture.md) for module contracts and [upstream comparisons and benchmarks](docs/architecture.md#upstream-comparison-and-performance-benchmarks) for the local notification workload.

[Local benchmark results](docs/benchmarks.md) include all six paired runs at each workload size and the measurement limits.

## License

This project is licensed under the [GNU Affero General Public License v3.0 only](LICENSE) (`AGPL-3.0-only`).

The bundled [HTM](ui/vendor/LICENSE-HTM), [Preact](ui/vendor/LICENSE-Preact) and [js-yaml](ui/vendor/LICENSE-js-yaml) libraries retain their own licenses.
