# API

## Responsibility

Offers the HTTP API under `/api/v2`. It converts between JSON and internal types, checks input and combines data from other modules. It has no rules of its own about alerts or silences.

## Interface

```rust
pub fn router(app: Arc<App>) -> axum::Router;
```

`App` is defined in [server](server.md).

| Method and path | Purpose | Success |
|---|---|---|
| `POST /api/v2/alerts` | Receive alerts | 200, empty |
| `POST /api/v2/alerts/dry-run` | Preview routes and groups for an alert batch | 200, array of previews in input order |
| `GET /api/v2/alerts` | List firing alerts | 200, array of alerts |
| `GET /api/v2/alerts/groups` | List groups with firing alerts | 200, array of groups |
| `GET /api/v2/silences` | List silences | 200, array of silences |
| `POST /api/v2/silences` | Create or change a silence | 200, `{"silenceID": "..."}` |
| `GET /api/v2/silence/{id}` | Get a silence | 200, silence |
| `DELETE /api/v2/silence/{id}` | End a silence | 200, empty |
| `GET /api/v2/receivers` | List distinct receiver map keys across group-producing nodes | 200, `[{"name": "..."}]` |
| `GET /api/v2/access` | Current identity, admin flag and scopes where the user can manage silences | 200, object |
| `GET /api/v2/teams` | List active team IDs in sorted order, including retained teams | 200, array of strings |
| `GET /api/v2/routes` | List qualified names of nodes that can deliver groups, including idle nodes | 200, e.g. `["shared/fallback", "payments/checkout"]` |
| `GET /api/v2/status` | Version, start time and configuration | 200, status |

The paths and most of the JSON are those of the original API. The differences are:

- A silence has `selector` (a string) instead of `matchers`.
- The `filter` query parameter for alerts and groups is a CEL selector. Silences have no `filter`.
- Silences have no `annotations`, and receivers and routes have no `labels`.

### Permissions

In [proxy mode](server.md#authentication), alert ingestion, dry runs and all data queries are public. Only silence changes and the session endpoint require login under `/api/v2`. `GET /api/v2/access` returns the current user's [permissions](../team-routing.md#team-permissions). For example, the first kind demo account receives the following response.

```json
{"user":"test1","admin":false,"writable":["payments"]}
```

The alert list returns each alert once. Group views can include that same alert under several nodes. The UI treats a 401 from `/access` as a guest session and continues loading public data.

### Receiving alerts

```json
[
  {
    "labels": { "alertname": "Down", "node": "n1" },
    "annotations": { "summary": "n1 is down" },
    "startsAt": "2026-01-01T10:00:00Z",
    "endsAt": "2026-01-01T10:04:00Z",
    "generatorURL": "http://prometheus.internal/graph"
  }
]
```

Only `labels` is required. Unknown fields are ignored. An absent time, `null` or the exact Go zero instant (`0001-01-01T00:00:00Z`) triggers the defaults below. The server compares UTC instants before truncating to milliseconds. All other times in year 1 are explicit.

| Given | Result |
|---|---|
| Neither time | Starts now, ends after `resolve_timeout` |
| Only the start | Ends at now plus `resolve_timeout` |
| Only the end | Starts now, or at the end time if that is earlier |
| Both | As given. The alert is invalid if it ends before it starts. |

After applying defaults, the server rejects an end before the start. An end time from `resolve_timeout` sets `ends_at_defaulted`. Annotations with empty values are dropped.

Both ingestion and dry run accept null `annotations` and `generatorURL` as empty values. Generated alert timestamps have millisecond precision. An alert is also invalid if it has no non-empty label or an empty label name. Ingestion stores the valid alerts. If some are invalid, the response is 400 and lists the index and reason of each.

### Previewing alerts

`POST /api/v2/alerts/dry-run` accepts the same JSON array as [alert ingestion](#receiving-alerts). Even a single alert goes in an array. The usual media type, body size, label and timestamp checks apply. Only labels affect route selection.

A successful response contains one preview per input in the same order, including repeated fingerprints. An empty array returns `[]`. A bare object or an invalid batch returns HTTP 400. The server lists all invalid entries by zero-based index using the same JSON error string as ingestion. A mixed batch produces no partial preview. Real ingestion still accepts the valid entries.

For example, with the bundled configuration this alert reaches the general fallback.

```json
[
  {"labels":{"alertname":"InstanceDown","cluster":"east","instance":"D","service":"other","severity":"warning"}}
]
```

```json
[
  {
    "fingerprint": "475b5757a518f2cf",
    "groups": [
      {
        "node": "fallback",
        "groupKey": "shared/fallback:{alertname=\"InstanceDown\", cluster=\"east\"}",
        "labels": {"alertname":"InstanceDown","cluster":"east"},
        "receivers": {"slack":"#triage"}
      }
    ],
    "selectorErrors": []
  }
]
```

- `fingerprint` identifies the complete normalized label set. Each group's `labels` contains just the effective grouping labels. Equal `groupKey` values identify the same route and group across alerts. The key is opaque to clients.
- `groups` lists direct matches in team and tree traversal order. A team match includes `team`. Only the single fallback omits it. Each match carries its own `receivers` map, which defaults to `{}`. Multiple nodes can produce distinct groups with identical maps. A predicted group can be new or already exist.
- A runtime selector error counts as a failed match. The response still returns HTTP 200 and includes an entry with `team`, `node` and `message` in `selectorErrors` for each failing selector visited. Skipped siblings do not run. Dry runs leave production selector counters and diagnostic rate limits untouched.
- The [offline CLI](cli.md#configuration) returns this same array format for one label set with `--output json`. All entries in an HTTP request share one reference time and one snapshot of the incoming pipeline. During reload drain that is the validated replacement, including retained teams. A later submission can see a different configuration.
- This operation evaluates routing only. It bypasses the live cache, publication, suppression, timers, deduplication and downstream delivery. Even an already ended alert gets a routing prediction. A match makes no promise of delivery.

### Returned alerts and groups

The server and CLI share the alert and silence types in `api::model`.

```json
{
  "labels": { "alertname": "Down", "node": "n1" },
  "annotations": { "summary": "n1 is down" },
  "startsAt": "2026-01-01T10:00:00.000Z",
  "endsAt": "2026-01-01T10:04:00.000Z",
  "updatedAt": "2026-01-01T10:00:05.000Z",
  "generatorURL": "http://prometheus.internal/graph",
  "fingerprint": "a1b2c3d4e5f60718",
  "receivers": [{ "name": "slack" }],
  "status": { "state": "active", "silencedBy": [], "inhibitedBy": [], "mutedBy": [] }
}
```

`state` is `suppressed` if any of the three lists is not empty, otherwise `active`. `mutedBy` has names of time intervals. It is filled only in groups, because it depends on the route.

Clients can track group expansion across refreshes using `groupKey`. A group is `{"groupKey": "...", "team": "data", "node": "database", "labels": {...}, "receivers": {"slack": "#database"}, "routeLabels": {}, "alerts": [...]}`. Fallback omits `team`. Each alert lists the distinct receiver map keys across all its matching nodes. Each group reports only its own node’s map. Groups are ordered by labels, then group key. Alerts are ordered by fingerprint.

| Parameter | For | Meaning |
|---|---|---|
| `filter` | alerts, groups | CEL selector; repeated ones must all match |
| `node` | groups | Exact node name or qualified `team/name`. Omit or leave empty for all nodes |
| `team` | alerts, groups, silences, routes, status | Exact routing team ID, `shared` for general fallback, omitted or empty for all teams. Repeating `team` returns HTTP 400 with the JSON string `"team: expected a single value"` |
| `receiver` | alerts, groups | One regular expression for a whole receiver map key, such as `slack`. Limited to 4096 bytes of input and 1 MiB of compiled size. Omit or leave empty to disable this filter |
| `active`, `silenced`, `inhibited` | alerts, groups | `false` leaves out alerts in that condition; default `true` |
| `muted` | groups | `false` leaves out groups whose alerts are all suppressed; default `true` |

For `/alerts/groups`, `team` and `node` must both match when supplied. A bare name matches across teams. A qualified name such as `payments/checkout` selects one node, excluding descendants. The fallback uses `shared/<name>`. Team roots only provide defaults, so `/routes` omits them.

For `/alerts`, the `team` and `receiver` filters select matching destinations. An alert appears once and is silenced only when **every selected team** silences it. In that case `silencedBy` contains all contributing IDs in sorted order. Otherwise it is empty. Global inhibition still applies. A team filter limits the receiver names to that team. Time windows affect group views only.

For `/alerts/groups`, receiver filtering checks the group’s node. Each group uses its team’s silences and its node’s time windows. Groups with empty receiver maps remain visible without a receiver filter. Groups without remaining alerts are omitted.

### Paging alerts and groups

Both GET endpoints return the original arrays by default. Set `limit=1` through `limit=1000` to get a page with `items`, `total`, `offset` and `nextOffset`. The zero-based `offset` defaults to zero. Filtering and sorting precede pagination. A null `nextOffset` ends the list. Each request reads a fresh snapshot, so concurrent changes can shift page boundaries. Use `synthetic=false` to hide alerts labeled `synthetic="true"` or `fingerprint` to select a single alert.

A group page returns summaries with `groupBy`, `alertCount`, `suppressedCount`, `syntheticCount`, `levels`, `oldest`, `title` and an initially empty `alerts` array. For example, fetch `alerts/groups?limit=100`, then request a selected `groupKey` with `limit=1&memberLimit=50&memberOffset=0`. The member limit is at most 100. Group pages also include `stats` for all matches. Set `overview=true` for per-team totals and node counts.

- `receiverKey` and `groupKey` select exact values. `search` matches labels, annotations, fingerprints and route fields. Set `sort` to `name`, `age` or `count`, with a leading minus sign to reverse the order.
- `individual=true` pages distinct fingerprints with their matching routes. `focus` starts the page one row before a selected fingerprint when possible. With `limit=1` it returns the selected fingerprint. An explicit `offset` takes precedence so a continuation can advance.
- `either=true` includes a dual-suppressed alert when either of the silenced or inhibited checkboxes is enabled. The default filtering behavior is unchanged.

For a streaming consumer, use `format=ndjson` without a page limit. Each line holds one alert or group. The `X-Total-Count` header gives the expected record count. A group includes all member fingerprints in `members` and route-specific statuses for suppressed members in `suppression`. Other members are active on that route. For a consistent join, compare the `X-Alertmanager-Snapshot-V1` process UUID on both responses, then match each fingerprint and its entry in `memberRevisions` to an alert with the same `snapshotRevision`. Treat missing or mismatched records as incomplete. The [MCP server](mcp.md) uses this representation.

### Querying firing groups

List current firing groups for the payments team on a standalone development server. In kind, [view these groups](http://127.0.0.1:8081/alertmanager/#/alerts?team=payments). Omit `team` to include all teams and the fallback. Add `&node=checkout` to select one node.

```sh
curl -fsS 'http://127.0.0.1:9093/api/v2/alerts/groups?team=payments' |
  jq '.[] | {groupKey, node, firing: (.alerts | length)}'
```

Remove the jq filter for complete alert details. The API includes suppressed firing alerts by default. Add `&silenced=false&inhibited=false&muted=false` for eligible firing alerts only. A route is time-muted while a mute interval matches or while none of its configured active intervals match. The API reflects live state even when the last notification was truncated or still awaits publication. It does not recover past membership.

### Silences

Request:

```json
{
  "id": "optional, to change a silence",
  "team": "payments",
  "selector": "labels.cluster == \"a\"",
  "startsAt": "2026-01-01T10:00:00Z",
  "endsAt": "2026-01-01T12:00:00Z",
  "createdBy": "sam",
  "comment": "Maintenance"
}
```

`team` is required on create and edit. Specify a configured team ID or `shared` for the general fallback. Missing, malformed and unknown owners on creation return HTTP 400. Everyone can view silences after team removal. Only admins can edit or end them. In proxy mode creation uses the authenticated identity and edits preserve the original creator regardless of the submitted `createdBy`.

For a new silence starting immediately, you can omit both timestamps and supply a positive integer `durationMs` instead. The server computes both times from the same clock reading when saving. For instance, `600000` gives ten minutes even if the form has been open for some time. Scheduled starts and edits require an explicit `endsAt`.

`startsAt` is optional, and an empty `id` counts as absent. The rules are in [silences](silences.md). An edit keeps the ID. Only `endsAt` and `comment` may change. Resend the original `team`, `selector` and `createdBy`. If supplied, `startsAt` must match. A change to these fields returns HTTP 400. Editing an expired record returns HTTP 409. Include the prior `updatedAt` as `expectedUpdatedAt` to reject concurrent edits with HTTP 409.

A returned silence has the same fields plus `updatedAt` and `"status": {"state": "active"}`, where the state is `pending`, `active` or `expired`.

`GET /silences` accepts an optional `team` filter (including removed team IDs) and the flags `active`, `pending` and `expired`, all `true` by default. The `filter` parameter returns HTTP 400 on this endpoint. Order: active by earliest end, then pending by earliest start, then expired by latest end.

### Status

```json
{
  "cluster": { "status": "disabled" },
  "versionInfo": { "version": "0.1.0", "revision": "abc1234" },
  "config": { "original": "teams_dir: ...", "teams": { "applied": ["data"], "retained": [], "skipped": [], "removed": [], "errors": [] } },
  "uptime": "2026-01-01T09:00:00.000Z"
}
```

`uptime` is the start time, as in the original. `original` is the effective configuration with secrets redacted. This combined view cannot be loaded as an input file.

`GET /status?format=routes` returns `config.routing` in place of the YAML string. Each entry gives a team, its owner groups and its destination branches with effective settings. The fallback has team `shared`. Use the same `team` filter to select one tree.

`GET /status?team=payments` limits `config.original` to that team's effective route tree, including the node maps and referenced time intervals. `team=shared` returns the general configuration including the fallback map. The reload report is global. `config.teams` describes the configuration in use, including any retained, skipped or removed teams. If a later reload failed, `config.rejectedReloadErrors` contains that attempt’s diagnostics. These supersede `config.teams.errors` when displaying current failures and disappear after an accepted reload. An unknown team has no groups and returns HTTP 404 on the status endpoint.

## Interactions

- Alert POSTs use `App::ingest_with` so timestamps and merge decisions share one reference time. Everything else reads the current pipeline, [silences](silences.md) and the alert store.
- Used by Prometheus, [ui](ui.md) and [cli](cli.md).

## Behavior

### Errors

An error response has a JSON string as its body, as in the original, for example `"selector: line 1, column 8: unknown function"`.

| Status | Cause |
|---|---|
| 400 | Invalid JSON, parameter, selector, alert, silence or silence ID format |
| 401 | Login required |
| 403 | Insufficient permission or rejected cross-origin write |
| 404 | Unknown silence, team configuration or path |
| 409 | The silence has expired or the supplied version is stale |
| 405 | Wrong method |
| 413 | Body larger than 10 MiB |
| 415 | `POST` without `Content-Type: application/json` |
| 500 | The store failed; details are only logged |
| 503 | Shutdown or routing worker failure |

Silence requests must contain one JSON object. Unknown fields, including `matchers`, return HTTP 400. Alert filters must be valid CEL expressions such as `labels.team == "db"`.

### Consistency and security

- Each request uses one `now` and one pipeline, even if a reload happens in between.
- Filters that fail at runtime for an alert leave that alert out.
- There are no CORS headers. Together with the required content type, this keeps other websites from changing silences through a user's browser.
- Use a trusted authentication proxy to enforce [team permissions](../team-routing.md#team-permissions).
