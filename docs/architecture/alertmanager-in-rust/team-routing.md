# Team-owned alert routing

**Configuration guide** · [Implementation tasks](team-routing-tasks.md) · [Current architecture](overview.md)

Teams own their routing trees and webhook definitions. Operators own the general configuration. Prometheus posts each alert once. Every team evaluates the same labels independently. A single general fallback handles alerts that match no team.

## File layout

Keep `--config-file` as the entry point. Require `teams_dir` and at least one usable team in every deployment. Use one routing model throughout. Supporting old Alertmanager configuration formats or preserving old keys is not required.

```text
alertmanager.yml
teams/
  payments/
    alertmanager.yml
    on-call.url
  platform/
    alertmanager.yml
```

### General file

```yaml
# alertmanager.yml
teams_dir: teams
global:
  resolve_timeout: 5m
  max_groups: 10000
  max_reload_buffer_alerts: 10000
  max_concurrent_webhooks: 64
route:
  name: fallback
  receiver: unmatched
  group_by: [alertname, cluster]
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
receivers:
  - name: unmatched
    webhook_configs:
      - url: https://hooks.example.org/triage
  - name: incident-log
    webhook_configs:
      - url: https://hooks.example.org/incidents
```

The general `route` supplies grouping and timing defaults and **one required fallback receiver**. Reject child routes there. General receiver definitions use bare names. The general fallback automatically refers to that namespace. A team never inherits the fallback receiver.

### Payments file

```yaml
# teams/payments/alertmanager.yml
route:
  name: payments
  group_wait: 5s
  routes:
    - name: checkout
      selector: 'labels.service == "checkout"'
      receiver: on-call
      continue: true
    - name: critical-checkout
      selector: 'labels.service == "checkout" && labels.severity == "critical"'
      receiver: shared/incident-log
receivers:
  - name: on-call
    webhook_configs:
      - url_file: on-call.url
        send_resolved: true
```

### Platform file

```yaml
# teams/platform/alertmanager.yml
route:
  name: platform
  routes:
    - name: critical
      selector: 'labels.severity == "critical"'
      receiver: shared/incident-log
```

Give each node a `name`, including the general fallback and every team root. Names are unique across all levels of a tree. Different teams may reuse a name. The UI and group API distinguish these with `team/name` or `shared/name` for the fallback. Renaming a node leaves the route ID, group keys and delivery history unchanged.

The team root contains optional overrides of the four grouping and timing fields and a nonempty `routes` list. It has no receiver, selector or `continue`. Each first-level branch must supply a receiver. Deeper branches can inherit it. A team can deliberately subscribe to everything with `selector: 'true'`. Teams using only shared receivers can omit `receivers`.

For this example, `teams/payments/on-call.url` contains a single webhook URL such as `https://hooks.example.org/payments`. Only the payments file and its own directory need to change when the team adds a receiver.

Keep silences, inhibition rules and time interval definitions global. Team branches can reference named intervals. A silence or inhibition can suppress the alert across every team. Reject `global`, `teams_dir`, `inhibit_rules` and `time_intervals` in team files.

## Expected deliveries

Assume one firing alert, no suppression and fresh notification history.

| Service | Severity | Payments | Platform | General fallback | Webhook calls |
|---|---|---|---|---|---:|
| checkout | critical | on-call and shared/incident-log | shared/incident-log | — | 3 |
| checkout | warning | on-call | — | — | 1 |
| search | critical | — | shared/incident-log | — | 1 |
| search | warning | — | — | shared/unmatched | 1 |

For critical checkout alerts the shared endpoint gets two independent messages. Payments waits 5 seconds and platform waits 30 seconds for a fresh group. The two calls have distinct `groupKey` values. Updating `continue` in payments cannot change the platform result.

### Routing algorithm

1. Compile team roots in ascending team ID order for reproducible output. For a new fingerprint, evaluate the ordered children of **every** team. There is no implicit match on an alert's `team` label. A cached match set is valid only within its configuration generation.
2. Within one tree, reuse the existing sibling order, `continue`, nested branch fallback and CEL error handling. A selector error is reported and counts as a nonmatch. An unmatched team root contributes zero targets.
3. After all teams finish, add the general fallback exactly once if the combined list is empty. This decision precedes time muting, silences, inhibition, webhook delivery and deduplication. A muted route, a receiver with zero webhooks or a failed delivery still counts as a route match.
4. Admit the combined targets as one batch. Store the alert once, observe it once for inhibition and share the alert across groups. Each group owns its timer, retries and firing/resolved history. Keep the existing process-wide group limit, reload buffer and webhook concurrency limit. One fingerprint submitted during drain uses one buffer slot regardless of fan-out. All distinct groups count toward `max_groups`. A capacity failure rejects the whole batch with HTTP 503.

## Identity and ownership

| Concern | Rule |
|---|---|
| Discovery | Resolve `teams_dir` relative to the general file. Inspect each immediate non-hidden team directory for exactly `alertmanager.yml`. No recursive includes or central list. Resolve credential, URL and TLS paths relative to the file declaring the receiver. |
| Team ID | Use the directory name. Require `[a-z][a-z0-9_-]*` and reserve `shared`. Keep a stable ID across edits. Directory enumeration order never enters a key. |
| Receiver definition | A bare name is unique in its own file. Reject empty names and names containing `/`. Two teams can both define `on-call`. |
| Receiver reference | A team resolves `on-call` only within itself and `shared/incident-log` only in the general registry. Reject unknown names and references to other teams. Do not implicitly fall back to a shared name. |
| Receiver output | Expose `payments/on-call` and `shared/incident-log` consistently in API filters, webhooks, CLI, logs and receiver metrics. Build clients once per canonical receiver. |
| Route and group IDs | Prefix the existing escaped route path with `team/<id>/`, for example `team/payments/{}/{…}`. Reserve `shared/{}` for general fallback. Keep existing sibling disambiguation and group label encoding. |
| Notification log | Keep the redb key of group key, receiver and integration. The team-specific group key separates two uses of the same shared receiver, even with identical selectors, labels and URLs. No schema change or team label injection. |

The directory layout supports per-team code review and ownership rules. It assumes trusted configuration authors. Every team can match any alert, and webhook credentials are read by one process. Review destinations and file references accordingly. This design provides no tenant access control.

## Reload and recovery

**Choose a working version per team, then publish one consistent generation.** A payments syntax error must not prevent platform from shipping a valid edit. Startup and reload handle errors as follows.

| Event | Outcome |
|---|---|
| Startup or offline validation | Check the entire directory. Fail on any error and list every affected file and field. No cached team version is available on cold start. |
| Existing team fails to load, validate or build its local clients | Keep that team's last successfully activated declaration and local clients. Apply valid changes elsewhere. Report the team as retained. |
| New team fails | Omit it, report it as skipped and retry on the next reload. |
| Team directory still exists but its YAML file is missing | Treat as an invalid team. A transient missing file must not remove a working tree. |
| Team directory removed from a successful listing | Remove that team. Keep old notification records until retention expires. Removed routes receive no synthetic resolutions. |
| Invalid team directory name | Startup and offline checks fail. Reload reports the invalid name and can apply other edits if every active team directory is still present. Otherwise reject the reload because the invalid name could represent a renamed active team. |
| Missing, unreadable or incomplete directory listing, or zero usable teams | Reject the reload. Avoid accidentally routing all traffic to fallback during a failed deployment. |
| Invalid general file, broken shared clients, incompatible retained team or combined group limit exceeded | Reject the reload before drain. Keep the whole active generation, including the previous per-team versions. |

Cache the last activated **declarations** in memory alongside compiled teams. Preserve which fields were omitted so a retained team can inherit new general defaults. Rebind its shared receiver and interval references against the candidate general configuration. If an old reference is now undefined, reject the combined candidate. For example, remove all uses of `shared/incident-log` before deleting its definition. File-backed URL and credential rotation still follows the normal runtime rules. Retaining a declaration cannot restore a deleted secret file.

Use this sequence for `SIGHUP` and `POST /-/reload`.

1. Discover files, compile the general settings, validate team candidates and build webhook clients outside the ingestion lock. Collect errors with source paths such as `teams/payments/alertmanager.yml:route.routes[0].receiver`. Redact values using existing rules. Compute unused shared receiver warnings across the final set.
2. Assemble the selected versions. Compare selected source paths, contents and TLS assets. Restoring a retained team to its previous YAML counts as recovery, even while another team remains invalid. Reject an unchanged partial configuration without draining when no team recovered or left the skipped list. Otherwise run one capacity preflight against firing alerts and pending resolutions. Only a successful preflight can start the staged handoff.
3. Let the existing dispatcher drain. Ingestion and HTTP views use the staged configuration. Reconcile inherited revisions and preserve pending membership and deadlines by stable group key and receiver. An ended member still belongs to a surviving branch even when a change to an earlier sibling’s `continue` would stop a fresh match. Activate once and update the last working team versions only on success. Preserve the shutdown guard.
4. Re-evaluate firing alerts on team additions and removals. A newly matching team can receive an immediate firing if the alert is already older than its wait. Unchanged teams retain cadence and deduplication. If no teams still match, fallback becomes eligible. Existing recipients can continue to believe an incident is firing after a route is removed. Plan route removals accordingly.

Keep the current empty HTTP 200 for a clean reload. For a partial reload return HTTP 200 with a JSON summary containing `applied`, `retained`, `skipped`, `removed` and sanitized `errors`. An invalid configuration returns HTTP 400. Shutdown interrupts a reload with HTTP 503 and preserves the previous validation metrics. Status keeps the active report in `config.teams` and exposes the latest rejection in `config.rejectedReloadErrors` until the next accepted reload. If all edits failed and nothing changed, report HTTP 400 and keep serving the previous generation. Log the same outcomes for signals. Mark `alertmanager_config_last_reload_successful` as 1 only for a clean load and advance the last fully successful timestamp only then. Show per-team load status separately so operators know which edits are live.

## Implementation boundaries

| Module | Responsibility |
|---|---|
| `config` | Separate discovery and source paths from YAML validation. Decode general and team documents with distinct allowed keys. Compile explicit receiver references through a scoped resolver. Reuse one validator for timing, grouping, CEL, interval references and webhooks. Keep a single effective receiver registry keyed by canonical name. Enumerate the general fallback and deliverable team nodes once through `Config::visit_routes` for both CLI counts and the route picker. |
| `dispatch/router` | Represent a general fallback and a sorted map of team roots. A team root is a list of branches with defaults, so it cannot accidentally dispatch. Extract the existing child traversal into a helper shared by team roots and nested branches. Use the match count at entry to each subtree when deciding local fallback. |
| `pipeline` | Own team version selection, staging, activation and reload reporting. Keep a single alert store, inhibitor, dispatcher and notifier. Team file loading and parsing stay outside dispatch. |
| `dispatch/planning`, `notify`, `store` | Retain every target even if receiver names coincide. Deduplicate receiver names only in the alert list. Reuse the existing semaphore, webhook clients, group timers and durable notification keys. Keep source locations for client construction errors. |
| `api`, `amtool`, UI | Show one alert with unique qualified receivers. Return separate groups with an additive `team` field, omitted for general fallback. Display team ownership on each group. Keep webhook v4 fields intact. Show the redacted effective configuration and retained/skipped status, never the rejected YAML. |

Both `amtool check-config alertmanager.yml` and `amtool config routes test --config-file alertmanager.yml service=checkout severity=critical` use the same strict loader as startup. Route testing prints team, receiver and route ID for all three matches in the example. A fallback row identifies the general file.

Use the same configuration-aware router constructor in `PipelineResources::build` and `amtool`. No standalone configuration path is supported.

## Rollout and limitations

- Validate the full configuration tree in CI on every team change. Deploy a complete version of the directory before triggering reload. Keep the last working files available for rollback. Retained declarations are process-local and cannot repair a bad deployment after restart.
- Moving from a single tree to team mode changes route and receiver identities. Active incidents may notify once again. Compare route-test output for representative alerts before switching. Rolling back to a single-file deployment requires restoring the previous binary and files. Avoid reusing a team ID for an unrelated team while old records are retained.
- Group count and selector work can grow with team count. For example, 10,000 distinct alert label sets matching ten teams can create 100,000 groups when every team groups by all labels. Measure cold routing, refreshes and reload memory before setting shared limits. A single team's growth can exhaust process-wide capacity.
- This work does not add per-team quotas, access control, durable alert ingestion, clustering or independent reload endpoints.
