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

The [example](examples/alertmanager.yml) keeps warnings local. Critical alerts go to `http://127.0.0.1:5001/alerts`. Start a receiver there or change the URL before sending critical alerts. To check a route offline, run `target/release/amtool config routes test --config-file examples/alertmanager.yml severity=critical`.

## Operations

- Use `GET /-/ready` for readiness, `GET /metrics` for Prometheus and `POST /-/reload` or `SIGHUP` for configuration reloads. A rejected configuration leaves the old pipeline running. Client validation checks local setup without sending webhooks.
- Restrict reload access at the reverse proxy. The server accepts command-line POSTs without an Origin header. It rejects foreign browser origins and cross-site fetches with HTTP 403. These checks do not authenticate a client.
- A firing alert older than `group_wait` triggers an immediate first flush, even if it joins a waiting group. Reload preserves the running `group_interval` for unchanged groups. New webhook destinations and interrupted deliveries get an immediate check. During reload, alert submissions and reads use the validated replacement configuration while old webhooks drain for up to five seconds. New groups count toward the replacement’s `max_groups` immediately. The server buffers the latest revision of each alert in memory and starts delivery timers after the drain. Time in the buffer counts toward `group_wait`.
- The UI and CLI send `expectedUpdatedAt` when editing a silence. A changed or expired silence returns HTTP 409. API clients can opt in by copying `updatedAt` from the original response. Omitting the field retains the unconditional update behavior, including replacement of expired silences.
- `global.max_reload_buffer_alerts` limits distinct alert fingerprints submitted during each reload drain. The default of `0` is unlimited. The example allows 10,000. Alerts carried over from the old configuration count only if submitted again. Repeated submissions of the same fingerprint share a slot, even across multiple routes. If a batch would exceed the limit, the server returns HTTP 503 without applying the batch. Retry after reload.
- `global.max_groups` caps the number of live groups. The default of `0` disables the cap. The example allows 10,000. Before rejecting a batch, the server discounts replays of known, fully processed resolutions. Unknown resolutions may still need delivery after a restart. A batch that still exceeds the cap gets HTTP 503 before any of its alerts are stored. A reload that would exceed the cap gets HTTP 400.
- `global.max_concurrent_webhooks` limits simultaneous delivery attempts across groups. It defaults to 64 and must be positive. Retry sleeps release the permit. The first wait for a permit can extend the flush deadline by up to ten seconds. Monitor contention with `alertmanager_notification_queue_seconds`. A queued delivery uses the alert snapshot from the start of the flush.
- Setting `ca_file` replaces the built-in TLS roots for that webhook. Include all required authorities in the file. Rotate file-backed credentials and URLs by atomic replacement.
- Silences and notification history live in `data/state.redb`. Use one process per data directory. To back up, stop the server and copy the file along with the configuration and referenced files. To recover, preserve the failed directory, restore a known good copy into a fresh directory and start the server with that `--data-dir`. Upstream snapshots use a different format.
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
