# Alertmanager in Rust

This single-instance server accepts Prometheus alerts, routes and groups them, applies silences and inhibition, and publishes immutable notifications to a queue. It includes an embedded web UI and a matching `amtool` CLI.

Routes, inhibition rules, silences and filters use [CEL](https://cel.dev) expressions. Convert matcher-based configurations and use the bundled CLI for silences. The current scope excludes clustering, templates, direct delivery and server-side authentication or TLS. Keep the server on a trusted network or configure an authenticated reverse proxy.

## Run locally

Use a current stable Rust toolchain. The build embeds the UI without a Node build step.

```sh
cargo build --release --locked --bins
target/release/amtool check-config examples/alertmanager.yml
target/release/alertmanager --config-file examples/alertmanager.yml \
  --listen-address=127.0.0.1:9093 --data-dir data
```

In another terminal, send an alert and open [the UI](http://127.0.0.1:9093/).

```sh
curl --fail -H 'Content-Type: application/json' \
  -d '[{"labels":{"alertname":"ApiDown","severity":"warning","cluster":"demo"}}]' \
  http://127.0.0.1:9093/api/v2/alerts
target/release/amtool --url http://127.0.0.1:9093 alert query
```

The [example](examples/alertmanager.yml) publishes an unmatched alert after 30 seconds with `receivers: {slack: "#triage"}`. A critical checkout alert produces three events. The payments checkout event carries both Slack and PagerDuty destinations. The other two events each carry `{slack: "#incidents"}`.

## Notification queue

**This build stops at queue publication.** The server makes no webhook requests. External consumers interpret the receiver map, manage credentials and handle delivery retries. The server and `amtool check-config` reject top-level receiver lists, singular `receiver` references, `webhook_configs` and `global.max_concurrent_webhooks`.

The development binary writes one JSON event per line to stdout and logs to stderr. Pipe stdout to a consumer or inspect a subset locally. Treat this stream as sensitive because it contains alert labels, annotations and URLs.

```sh
target/release/alertmanager --config-file examples/alertmanager.yml \
  --listen-address=127.0.0.1:9093 --data-dir data \
  --notification-queue-capacity 1024 | jq -c '{id, team, node, groupKey, receivers, status}'
```

A group commits its notification and deduplication history together in a redb **transactional outbox**. A process-wide publisher sends pending events in order per `groupKey`. If publication fails, it retries the same snapshot and UUID with backoff. It removes the event only after queue acknowledgement. A restart resumes pending work even if the route has since been removed.

Delivery to the queue is **at least once** after the local commit, assuming the data directory survives and the queue eventually accepts the event. Consumers should deduplicate by `id`. The built-in development queue acknowledges admission to memory and holds up to 1,024 events per subscriber by default. A crash can still lose an accepted event before stdout or a subscriber reads it. Kafka is a future backend. See the [queue contract](docs/architecture/alertmanager-in-rust/modules/notify.md) for details.

## Team configuration

Every deployment requires a general file with `teams_dir` and at least one team. Operators own the fallback route, timing defaults, limits, inhibition and time intervals. Silences apply across teams. Add `teams/<team>/alertmanager.yml` for each team. See [payments](examples/teams/payments/alertmanager.yml) and [platform](examples/teams/platform/alertmanager.yml).

Team roots supply timing and grouping defaults only. Declare `receivers` on individual branches or on the general fallback. A team root with a `receivers` field fails validation.

Give every route a `name`, including the general fallback and each team root. Names must be unique within a tree. Different teams can reuse a name. Avoid slashes, control characters and surrounding whitespace. Renaming a node preserves its group keys and notification history.

Use the **Team** selector in the UI to filter alert groups and configuration. The selection stays in the URL when you switch between Alerts and Status. Choose **General fallback** for unmatched groups and general settings.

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

The offline command shows matching nodes, receivers, grouping labels, group keys and route IDs. Use `--output json` to compare a local prediction with the [dry-run API](docs/architecture/alertmanager-in-rust/modules/api.md#previewing-alerts). For example, this command tests the same labels as the HTTP request below.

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

A preview uses the configuration currently receiving alerts. It creates no alerts or groups and sends no notifications. See the [API contract](docs/architecture/alertmanager-in-rust/modules/api.md#previewing-alerts) for the response and [observability guide](docs/architecture/alertmanager-in-rust/observability.md) for delivery checks and proposed audit tooling.

### Switching from a single file

1. Keep the old binary and configuration for rollback. Put grouping defaults and the fallback in the general `route`. Move its child branches into team files under `route.routes`. Review any former sibling stopping rules across teams, since `continue` only affects siblings in the same tree.
2. Replace named receiver references with a `receivers` map on each node that needs destinations, including any child that previously inherited them. Move credentials to external consumers.
3. Validate the full directory with `amtool check-config` and probe representative labels. Deploy the binary and complete tree together. Changing route IDs can trigger repeat notifications for active incidents. To roll back the switch, restore the prior binary and files together. Rollback can also repeat notifications.
4. For subsequent edits, publish all files before reload. A partial reload can retain a broken team's prior declaration in memory. Repair the files and validate again before restarting. See the [routing and recovery guide](docs/architecture/alertmanager-in-rust/team-routing.md) for removal and shared dependency rules.

## Operations

- Use `GET /-/ready` for readiness, `GET /metrics` for Prometheus and `POST /-/reload` or `SIGHUP` for configuration reloads. A clean reload returns an empty HTTP 200. A partial reload returns HTTP 200 with a JSON report of applied, retained, skipped and removed teams and errors. Review `config.teams` in `GET /api/v2/status` or the UI. A partial or rejected reload sets `alertmanager_config_last_reload_successful` to 0. HTTP 400 leaves the old pipeline running. Status includes `config.rejectedReloadErrors` alongside the active team report until the next accepted reload. The Status page shows the latest errors above the active configuration. Select **All teams** to see the full list. A reload interrupted by shutdown returns HTTP 503 and leaves the validation metrics unchanged. A failed routing worker during preflight also returns HTTP 503 and marks the reload unsuccessful.
- Restrict reload access at the reverse proxy. The server accepts command-line POSTs without an Origin header. It rejects foreign browser origins and cross-site fetches with HTTP 403. These checks do not authenticate a client.
- A firing alert older than `group_wait` triggers an immediate first flush, even if it joins a waiting group. Reload preserves the running `group_interval` for unchanged groups. An interrupted flush gets an immediate check. During reload, alert submissions and reads use the validated replacement configuration while the old dispatcher finishes local flushes with up to five seconds of grace. Queue acknowledgement is independent of this handoff. New groups count toward the replacement’s `max_groups` immediately. Alerts go directly into the replacement groups. Their timers start after the handoff and time already spent waiting counts toward `group_wait`.
- The UI and CLI send `expectedUpdatedAt` when editing a silence. A changed or expired silence returns HTTP 409. API clients can opt in by copying `updatedAt` from the original response. Omitting the field retains the unconditional update behavior, including replacement of expired silences.
- Remove `global.max_reload_buffer_alerts` from existing configurations before upgrading. Reloads use the same group admission rules as ordinary ingestion. There is no additional limit on distinct alerts during a reload.
- `global.max_groups` caps the number of live groups. The default of `0` disables the cap. The example allows 10,000. With the cap enabled, the server checks every batch containing resolutions against settled notification history. This keeps known replays from taking the last free slot on a branch that has already processed them. The check can wait for an in-progress disk transaction. A branch with an unexpired committed firing still requires its resolution even if another branch has finished. The server remembers collected fingerprints for five minutes after cleanup. Unknown resolutions may still need delivery after a restart. A batch that still exceeds the cap gets HTTP 503 before any of its alerts are stored. That rejection includes refreshes of existing groups. Retry those promptly in a separate batch so their previous deadlines do not expire. A reload that would exceed the cap gets HTTP 400.
- With no `endsAt`, the server uses the batch registration time plus `global.resolve_timeout`. It uses the same time to classify and merge refreshes, even if another batch delays publication. Refreshes can extend an explicit deadline but cannot shorten it while the alert is firing. To resolve a firing alert immediately, send an end time between its start and the current time, inclusive. An earlier end time is treated as a replay from a previous firing. This also applies when the server inferred the current start time. Once resolved, older resolutions and unchanged replays leave pending group members untouched.
- Each event includes all eligible alerts in the group. Capacity limits count events, so monitor the size of large groups separately.
- Silences, notification history and pending events live in `data/state.redb`. When writing notification history, the server uses the greater of `--retention` and twice the longer of `group_interval` and `repeat_interval`. A group that still observes a known firing renews history when needed to cover its next check without resetting the repeat timer. Expired history stops affecting delivery decisions at its deadline, even before the next disk cleanup. Use one process per data directory. To back up, stop the server and copy the file along with the configuration and referenced files. To recover, preserve the failed directory, restore a known good copy into a fresh directory and start the server with that `--data-dir`. Upstream snapshots use a different format.
- HTTP 200 from `POST /api/v2/alerts` confirms acceptance in memory. A crash can lose alerts before the outbox commit, including those received during reload. Follow the [Alertmanager client guidance](https://github.com/prometheus/alertmanager/blob/main/docs/alerts_api.md#expectations-from-clients) by refreshing firing alerts regularly and resending resolutions for up to five minutes.
- See the [metrics guide](docs/architecture/alertmanager-in-rust/observability.md#current-signals) for admission failures, group sizes, flush outcomes, queue retries and reload timing. [Update existing dashboards](docs/architecture/alertmanager-in-rust/observability.md#updating-dashboards) for the removed queue integration label and the new failure counter.
- Pending entries never expire. Monitor `alertmanager_outbox_pending`, `alertmanager_outbox_oldest_age_seconds`, `alertmanager_group_flushes_total{outcome="failed"}` and free disk space. A full disk can prevent new commits. Protect the data directory because it now holds complete notification payloads.
- Back up `state.redb` before upgrading. The first open upgrades format 1 to 2. Older binaries cannot read format 2. Restoring an earlier backup can lose newer events or replay older events.
- Publication history is per `groupKey` in the `queue/v1` namespace. Editing the map leaves the timer and history intact. The next scheduled publication uses the new map, even if it is a resolution. Previously accepted events keep their original map. Upgrading from direct webhooks can generate a new firing notification for an active group. Resolutions qualify only for firings previously committed to the outbox. Removing and reusing a route can resume deduplication until history expires.

## Verification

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

See the [architecture overview](docs/architecture/alertmanager-in-rust/overview.md) for module contracts and [upstream comparisons and benchmarks](docs/architecture/alertmanager-in-rust/overview.md#upstream-comparison-and-performance-benchmarks) for the local notification workload.

[Local benchmark results](docs/benchmarks.md) include all six paired runs at each workload size and the measurement limits.

## License

This project is licensed under the [GNU Affero General Public License v3.0 only](LICENSE) (`AGPL-3.0-only`).

The bundled [HTM](ui/vendor/LICENSE-HTM) and [Preact](ui/vendor/LICENSE-Preact) libraries retain their own licenses.
