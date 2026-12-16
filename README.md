# Alertmanager in Rust

This single-instance server accepts Prometheus alerts, routes and groups them, applies silences and inhibition, and sends version 4 webhook payloads. It includes an embedded web UI and a matching `amtool` CLI.

Routes, inhibition rules, silences and filters use [CEL](https://cel.dev) expressions. Convert matcher-based configurations and use the bundled CLI for silences. The current scope excludes clustering, templates, other receiver types and server-side authentication or TLS. Keep the server on a trusted network or configure an authenticated reverse proxy.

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

The [example](examples/alertmanager.yml) sends unmatched alerts to `http://127.0.0.1:5001/triage`. Start a local webhook recorder on port 5001 to see requests, or edit the destinations before posting. A critical checkout alert produces three deliveries. Payments calls `/payments` and `/incidents`, and platform independently calls `/incidents`.

## Team configuration

Every deployment requires a general file with `teams_dir` and at least one team. Operators own the fallback receiver, shared receivers, timing defaults, limits, inhibition and time intervals. Silences apply across teams. Add `teams/<team>/alertmanager.yml` for each team. See [payments](examples/teams/payments/alertmanager.yml) and [platform](examples/teams/platform/alertmanager.yml).

Give every route a `name`, including the general fallback and each team root. Names must be unique within a tree. Different teams can reuse a name. Avoid slashes, control characters and surrounding whitespace. Renaming a node preserves its group keys and notification history.

Use the **Team** selector in the UI to filter alert groups and configuration. The selection stays in the URL when you switch between Alerts and Status. Choose **General fallback** for unmatched groups and general settings.

On Alerts, select a team and leave **Routing node** set to **All nodes** to see groups across its entire tree. Selecting a node shows only groups it delivers directly, excluding its children. Changing teams resets the node selection. CEL and suppression filters still apply.

Group badges come from the `severity` label on the alerts currently shown. The sender usually sets it in a Prometheus rule. The UI colors `critical` red and `warning` amber. Routing rules can match the label and leave its value unchanged.

The server evaluates all trees. A team may reference its own receivers by bare name or general receivers as `shared/name`. Only when no team matches does the general fallback run. API queries, webhooks and metrics use qualified receiver names. Use `groupKey` to distinguish groups that share a receiver. All team authors must be trusted because any tree can select any alert and reference files accessible to the server.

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

The response is an array of previews in input order. With the example configuration, this alert matches `payments/checkout`, `payments/critical-checkout` and `platform/critical`. The last two groups share a receiver but have different `groupKey` values. Compare keys across results to check whether alerts would group together. Check `selectorErrors` for routes that failed to evaluate.

A preview uses the configuration currently receiving alerts. It creates no alerts or groups and sends no notifications. See the [API contract](docs/architecture/alertmanager-in-rust/modules/api.md#previewing-alerts) for the response and [observability guide](docs/architecture/alertmanager-in-rust/observability.md) for delivery checks and proposed audit tooling.

### Switching from a single file

1. Keep the old binary and configuration for rollback. Put grouping defaults and the fallback in the general `route`. Move its child branches into team files under `route.routes`. Give every first-level branch an explicit receiver. Review any former sibling stopping rules across teams, since `continue` only affects siblings in the same tree.
2. Move local receivers and their files together. Keep real webhook URLs and credentials outside version control. The example URL file points to localhost. Resolve relative paths from the file declaring the receiver. Check permissions on rotating URL and credential files separately, since the server reads them at send time.
3. Validate the full directory with `amtool check-config` and probe representative labels. Deploy the binary and complete tree together. Changing route IDs and receiver names can trigger repeat notifications for active incidents. To roll back the switch, restore the prior binary and files together. Rollback can also repeat notifications.
4. For subsequent edits, publish all files before reload. A partial reload can retain a broken team's prior declaration in memory. Repair the files and validate again before restarting. See the [routing and recovery guide](docs/architecture/alertmanager-in-rust/team-routing.md) for removal and shared dependency rules.

## Operations

- Use `GET /-/ready` for readiness, `GET /metrics` for Prometheus and `POST /-/reload` or `SIGHUP` for configuration reloads. A clean reload returns an empty HTTP 200. A partial reload returns HTTP 200 with a JSON report of applied, retained, skipped and removed teams and errors. Review `config.teams` in `GET /api/v2/status` or the UI. A partial or rejected reload sets `alertmanager_config_last_reload_successful` to 0. HTTP 400 leaves the old pipeline running. Status includes `config.rejectedReloadErrors` alongside the active team report until the next accepted reload. The Status page shows the latest errors above the active configuration. Select **All teams** to see the full list. A reload interrupted by shutdown returns HTTP 503 and leaves the validation metrics unchanged. Client validation checks local setup without sending webhooks.
- Restrict reload access at the reverse proxy. The server accepts command-line POSTs without an Origin header. It rejects foreign browser origins and cross-site fetches with HTTP 403. These checks do not authenticate a client.
- A firing alert older than `group_wait` triggers an immediate first flush, even if it joins a waiting group. Reload preserves the running `group_interval` for unchanged groups. New webhook destinations and interrupted deliveries get an immediate check. During reload, alert submissions and reads use the validated replacement configuration while old webhooks drain for up to five seconds. New groups count toward the replacement’s `max_groups` immediately. The server buffers the latest revision of each alert in memory and starts delivery timers after the drain. Time in the buffer counts toward `group_wait`.
- The UI and CLI send `expectedUpdatedAt` when editing a silence. A changed or expired silence returns HTTP 409. API clients can opt in by copying `updatedAt` from the original response. Omitting the field retains the unconditional update behavior, including replacement of expired silences.
- `global.max_reload_buffer_alerts` limits distinct alert fingerprints submitted during each reload drain. The default of `0` is unlimited. The example allows 10,000. Alerts carried over from the old configuration count only if submitted again. Repeated submissions of the same fingerprint share a slot, even across multiple routes. If a batch would exceed the limit, the server returns HTTP 503 without applying the batch. Retry after reload.
- `global.max_groups` caps the number of live groups. The default of `0` disables the cap. The example allows 10,000. Before rejecting a batch, the server discounts known resolution replays on branches that have already processed them. It remembers collected fingerprints for five minutes after cleanup. Unknown resolutions may still need delivery after a restart. A batch that still exceeds the cap gets HTTP 503 before any of its alerts are stored. A reload that would exceed the cap gets HTTP 400.
- With no `endsAt`, the server uses the batch registration time plus `global.resolve_timeout`. It uses the same time to classify and merge refreshes, even if another batch delays publication. Refreshes can extend an explicit deadline but cannot shorten it while the alert is firing. A sender can resolve the alert immediately by supplying an end time at or before the current time.
- Remove `max_alerts` from webhook configurations before upgrading. Validation rejects this key, including `max_alerts: 0`. Each webhook sends all eligible alerts in one request. Check receiver size limits for large groups.
- `global.max_concurrent_webhooks` limits simultaneous delivery attempts across groups. It defaults to 64 and must be positive. File-backed URL checks have a separate pool of the same size. Retry sleeps release the permit. The first wait for a permit can extend the flush deadline by up to ten seconds. Monitor contention with `alertmanager_notification_queue_seconds`. A queued delivery uses the alert snapshot from the start of the flush.
- Setting `ca_file` replaces the built-in TLS roots for that webhook. Include all required authorities in the file. Rotate file-backed credentials and URLs by atomic replacement.
- Silences and notification history live in `data/state.redb`. Expired history stops affecting delivery decisions at its deadline, even before the next disk cleanup. Use one process per data directory. To back up, stop the server and copy the file along with the configuration and referenced files. To recover, preserve the failed directory, restore a known good copy into a fresh directory and start the server with that `--data-dir`. Upstream snapshots use a different format.
- HTTP 200 from `POST /api/v2/alerts` confirms acceptance in memory. A crash can lose alerts before delivery, including those buffered during reload. Follow the [Alertmanager client guidance](https://github.com/prometheus/alertmanager/blob/main/docs/alerts_api.md#expectations-from-clients) by refreshing firing alerts regularly and resending resolutions for up to five minutes.
- After a webhook accepts a delivery, the server remembers it across write failures and reloads. A delivery can repeat if the process stops before saving that history. Receivers should tolerate duplicates.
- On upgrade, history without a destination digest can cause one early repeat of a firing group. Known resolutions still qualify for delivery. Each attempt checks the current webhook URL. A rotated endpoint receives current firing alerts and only resolutions from its own history. Disabled and muted resolutions clear history even when the URL file is unavailable. History follows the group, receiver and configured URL or URL file path across webhook reordering. Identical entries are distinguished by their order of occurrence. The server also reads older history keyed by integration index. Removing a route or receiver leaves its history until retention expires, so reusing a key can resume deduplication. Selectors containing `%` or `}` and group label names containing punctuation other than `_` may also have new group keys.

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

See the [architecture overview](docs/architecture/alertmanager-in-rust/overview.md) for module contracts and [upstream comparisons and benchmarks](docs/architecture/alertmanager-in-rust/overview.md#upstream-comparison-and-performance-benchmarks) for the local webhook workload.

[Local benchmark results](docs/benchmarks.md) include all six paired runs at each workload size and the measurement limits.

## License

This project is licensed under the [GNU Affero General Public License v3.0 only](LICENSE) (`AGPL-3.0-only`).

The bundled [HTM](ui/vendor/LICENSE-HTM) and [Preact](ui/vendor/LICENSE-Preact) libraries retain their own licenses.
