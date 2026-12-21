# Team-owned alert routing

**Configuration guide** · [Current architecture](architecture.md)

Teams own their routing trees and node receiver maps. Operators own the general configuration. Prometheus posts each alert once. Every team evaluates the same labels independently. A single general fallback handles alerts that match no team.

## File layout

Keep `--config-file` as the entry point. Require `teams_dir` and at least one usable team in every deployment. Use one routing model throughout. Supporting old Alertmanager configuration formats or preserving old keys is not required.

```text
alertmanager.yml
teams/
  payments/
    alertmanager.yml
  platform/
    alertmanager.yml
```

### General file

```yaml
# alertmanager.yml
teams_dir: teams
global:
  resolve_timeout: 5m
route:
  name: fallback
  receivers: {slack: "#triage"}
  group_by: [alertname, cluster]
  group_wait: 30s
  group_interval: 5m
  repeat_interval: 4h
```

The general `route` supplies grouping and timing defaults. Its receiver map applies only to the fallback group. Put all child routes in team files.

### Payments file

```yaml
# teams/payments/alertmanager.yml
owner_groups: [payments-oncall, payments-leads]
route:
  name: payments
  group_wait: 5s
  routes:
    - name: checkout
      selector: 'labels.service == "checkout"'
      receivers: {slack: "#payments-on-call", pagerduty: payments}
      continue: true
    - name: critical-checkout
      selector: 'labels.service == "checkout" && labels.severity == "critical"'
      receivers: {slack: "#incidents"}
```

### Platform file

```yaml
# teams/platform/alertmanager.yml
route:
  name: platform
  routes:
    - name: critical
      selector: 'labels.severity == "critical"'
      receivers: {slack: "#incidents"}
```

Give each node a `name`, including the general fallback and every team root. Names are unique across all levels of a tree. Different teams may reuse a name. The UI and group API distinguish these with `team/name` or `shared/name` for the fallback. Renaming a delivery node changes its route ID and group keys. Renaming a team root leaves its children’s keys unchanged.

The team root supplies optional grouping and timing overrides and a nonempty `routes` list. It never produces a group and cannot declare `receivers`. A team can subscribe to everything with `selector: 'true'` on a branch.

Each node owns an independent `receivers` map. Use nonblank string keys and string values. Quote channel names starting with `#`. A child carries only its own entries, even if a parent uses different keys. Omission and `receivers: {}` both yield an empty map. This still counts as a match and still produces a queue event. No top-level receiver declarations are needed.

Silences apply to every matching node of one team, or to the general fallback under `shared`. They are stored independently of configuration. Removing and restoring a directory with the same team ID preserves unexpired silences. Inhibition rules and time interval definitions stay global. Team branches can reference named intervals. Reject `global`, `teams_dir`, `inhibit_rules` and `time_intervals` in team files.

## Expected deliveries

Assume one firing alert, no suppression and fresh notification history.

| Service | Severity | Payments | Platform | General fallback | Queue events |
|---|---|---|---|---|---:|
| checkout | critical | `checkout` and `critical-checkout` | `critical` | — | 3 |
| checkout | warning | `checkout` | — | — | 1 |
| search | critical | — | `critical` | — | 1 |
| search | warning | — | — | `fallback` | 1 |

For a critical checkout alert the `checkout` group publishes one event containing both `slack` and `pagerduty`. The other two groups both specify `#incidents`. Each has a distinct `groupKey` and independent timing. Payments waits 5 seconds and platform waits 30 seconds for a fresh group. Updating `continue` in payments cannot change the platform result.

### Routing algorithm

1. Compile team roots in ascending team ID order for reproducible output. For a new fingerprint, evaluate the ordered children of **every** team. There is no implicit match on an alert's `team` label. A cached match set is valid only within its configuration generation.
2. Within one tree, reuse the existing sibling order, `continue`, nested branch fallback and CEL error handling. A selector error is reported and counts as a nonmatch. An unmatched team root contributes zero targets.
3. After all teams finish, add the general fallback exactly once if the combined list is empty. This decision precedes time muting, silences, inhibition, queue publishing and deduplication. A muted route or a failed publication still counts as a route match.
4. Publish the combined targets as one batch. Store the alert once, observe it once for inhibition and share it across groups. Each group owns its timer, retries and firing/resolved history. During a reload, publish incoming batches into the replacement groups.

## Identity and ownership

| Concern | Rule |
|---|---|
| Discovery | Resolve `teams_dir` relative to the general file. Inspect each immediate non-hidden team directory for exactly `alertmanager.yml`. No recursive includes or central list. |
| Team ID | Use the directory name. Require `[a-z][a-z0-9_-]*` and reserve `shared`. Keep a stable ID across edits. Directory enumeration order never enters a key. |
| Receiver map | Include the matching node’s map in group and dry-run responses and in each queue event. Use team and node in publication metrics. |
| Route and group IDs | Use `team/<id>/<node>` or `shared/<fallback>`, then append the sorted group labels to form the [group key](modules/dispatch.md#groups). Node position, selectors and receiver maps do not enter the key. |
| Notification log | Track membership committed to the outbox per group. Changing a receiver map preserves timers and history. Pending snapshots retain their original map. The next group decision uses the new map, even if the next event is a resolution. |

The directory layout supports per-team code review and ownership rules. It assumes trusted configuration authors. Every team can match any alert, and queue subscribers can see notifications across teams. Keep credentials in consumers and check destination permissions there. The UI and API expose alerts and configuration to anyone with network access.

## Team permissions

Viewing alerts, groups, silences, dry runs and effective configuration requires no login. The same alert can appear in several teams' groups. Each team manages only its own silences.

In [proxy mode](modules/server.md#authentication), sign in to create, edit or end a silence. Set `owner_groups` alongside `route` in a team file. Membership in any listed group grants permission for that team. Matching is case sensitive. Omitted or empty lists leave writes to admins. Empty names, surrounding whitespace, commas and duplicate entries in a list are rejected.

The general file's `owner_groups` controls only the `shared` fallback. Its optional `admin_groups` grants permission to manage all silences, including those of removed teams, and trigger HTTP reloads. Neither setting grants permission to edit files through the API. An invalid team reload retains its last working permissions with the routing tree. Removing a team leaves its silences visible until expiry and retention cleanup.

## Reload and recovery

**Choose a working version per team, then publish one consistent generation.** A payments syntax error must not prevent platform from shipping a valid edit. Startup and reload handle errors as follows.

| Event | Outcome |
|---|---|
| Startup or offline validation | Check the entire directory. Fail on any error and list every affected file and field. No cached team version is available on cold start. |
| Existing team fails to load or validate | Keep that team's last successfully activated declaration. Apply valid changes elsewhere. Report the team as retained. |
| New team fails | Omit it, report it as skipped and retry on the next reload. |
| Team directory still exists but its YAML file is missing | Treat as an invalid team. A transient missing file must not remove a working tree. |
| Team directory removed from a successful listing | Remove that team. Keep old notification records until retention expires. Removed routes receive no synthetic resolutions. |
| Invalid team directory name | Startup and offline checks fail. Reload reports the invalid name and can apply other edits if every active team directory is still present. Otherwise reject the reload because the invalid name could represent a renamed active team. |
| Missing, unreadable or incomplete directory listing, or zero usable teams | Reject the reload. Avoid accidentally routing all traffic to fallback during a failed deployment. |
| Invalid general file or incompatible retained team | Reject the reload before drain. Keep the whole active generation, including the previous per-team versions. |

Cache the last activated **declarations** in memory alongside compiled teams. Preserve which fields were omitted so a retained team can inherit new general defaults. Rebind its interval references against the candidate general configuration. If an old interval is now undefined, reject the combined candidate.

Use this sequence for `SIGHUP` and `POST /-/reload`.

1. Discover files, compile the general settings, validate team candidates outside the ingestion lock. Collect errors with source paths such as `teams/payments/alertmanager.yml:route.routes[0].receivers.slack`. Redact values using existing rules.
2. Assemble the selected versions. Compare selected source paths and YAML contents. Restoring a retained team to its previous YAML counts as recovery, even while another team remains invalid. Reject an unchanged partial configuration without draining when no team recovered or left the skipped list. Otherwise stage firing alerts and pending resolutions under the selected configuration. Only a successful preflight can start the staged handoff.
3. Let the existing dispatcher drain. Ingestion and HTTP views use the staged configuration. Reconcile inherited revisions and preserve pending membership and deadlines by stable group key. An ended member still belongs to a surviving branch even when a change to an earlier sibling’s `continue` would stop a fresh match. Activate once and update the last working team versions only on success. Preserve the shutdown guard.
4. Re-evaluate firing alerts on team additions and removals. A newly matching team can receive an immediate firing if the alert is already older than its wait. Unchanged teams retain cadence and deduplication. If no teams still match, fallback becomes eligible. Existing recipients can continue to believe an incident is firing after a route is removed. Plan route removals accordingly.

Keep the current empty HTTP 200 for a clean reload. For a partial reload return HTTP 200 with a JSON summary containing `applied`, `retained`, `skipped`, `removed` and sanitized `errors`. An invalid configuration returns HTTP 400. Shutdown interrupts a reload with HTTP 503 and preserves the previous validation metrics. Status keeps the active report in `config.teams` and exposes the latest rejection in `config.rejectedReloadErrors` until the next accepted reload. If all edits failed and nothing changed, report HTTP 400 and keep serving the previous generation. Log the same outcomes for signals. Mark `alertmanager_config_last_reload_successful` as 1 only for a clean load and advance the last fully successful timestamp only then. Show per-team load status separately so operators know which edits are live.

## Implementation boundaries

| Module | Responsibility |
|---|---|
| `config` | Separate discovery and source paths from YAML validation. Decode general and team documents with distinct allowed keys. Validate each node’s receiver map locally. Reuse one validator for timing, grouping, CEL and interval references. Enumerate the general fallback and deliverable team nodes once through `Config::visit_routes` for both CLI counts and the route picker. |
| `dispatch/router` | Represent a general fallback and a sorted map of team roots. A team root is a list of branches with defaults, so it cannot accidentally dispatch. Extract the existing child traversal into a helper shared by team roots and nested branches. Use the match count at entry to each subtree when deciding local fallback. |
| `pipeline` | Own team version selection, staging, activation and reload reporting. Keep a single alert store, inhibitor, dispatcher and notifier. Team file loading and parsing stay outside dispatch. |
| `dispatch/planning`, `notify`, `store` | Retain every target even if receiver maps coincide. Deduplicate integration keys in the alert list. Share the publisher across generations and keep independent timers and notification history. |
| `api`, `amtool`, UI | Show one alert with unique integration keys. Return separate groups with an additive `team` field, omitted for general fallback. Display team ownership on each group. Show the redacted effective configuration and retained/skipped status, never the rejected YAML. |

Both `amtool check-config alertmanager.yml` and `amtool config routes test --config-file alertmanager.yml service=checkout severity=critical` use the same strict loader as startup. Route testing prints team, receiver map and route ID for all three matches in the example. A fallback row identifies the general file.

Use the same configuration-aware router constructor in `PipelineResources::build` and `amtool`. No standalone configuration path is supported.

## Rollout and limitations

- Validate the full configuration tree in CI on every team change. Deploy a complete version of the directory before triggering reload. Keep the last working files available for rollback. Retained declarations are process-local and cannot repair a bad deployment after restart.
- Moving from a single tree to team mode changes route identities. Active incidents may notify once again. Compare route-test output for representative alerts before switching. Rolling back to a single-file deployment requires restoring the previous binary and files. Avoid reusing a team ID for an unrelated team while old records are retained.
- Group count and selector work can grow with team count. For example, 10,000 distinct alert label sets matching ten teams can create 100,000 groups when every team groups by all labels. Monitor live groups and process memory during normal traffic and reloads. A single team can exhaust the memory available to all teams.
- This work does not add per-team quotas, durable alert ingestion, clustering or independent reload endpoints.
