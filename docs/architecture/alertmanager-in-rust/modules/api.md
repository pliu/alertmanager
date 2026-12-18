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
| `GET /api/v2/teams` | List active team IDs in sorted order, including retained teams | 200, array of strings |
| `GET /api/v2/routes` | List qualified names of nodes that can deliver groups, including idle nodes | 200, e.g. `["shared/fallback", "payments/checkout"]` |
| `GET /api/v2/status` | Version, start time and configuration | 200, status |

The paths and most of the JSON are those of the original API. The differences are:

- A silence has `selector` (a string) instead of `matchers`.
- The `filter` query parameter for alerts and groups is a CEL selector. Silences have no `filter`.
- Silences have no `annotations`, and receivers and routes have no `labels`.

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

Only `labels` is required. Unknown fields are ignored. A time that is absent, `null` or in year 1 counts as not given, because Go clients send a zero time.

| Given | Result |
|---|---|
| Neither time | Starts now, ends after `resolve_timeout` |
| Only the start | Ends at now plus `resolve_timeout` |
| Only the end | Starts now, or at the end time if that is earlier |
| Both | As given. The alert is invalid if it ends before it starts. |

After applying defaults, the server rejects an end before the start. An end time from `resolve_timeout` sets `ends_at_defaulted`. Annotations with empty values are dropped.

Both ingestion and dry run accept null `annotations` and `generatorURL` as empty values. Generated alert timestamps have millisecond precision. An alert is also invalid if it has no non-empty label or an empty label name. If the valid alerts would exceed `global.max_groups`, the entire batch is rejected with HTTP 503. Otherwise valid alerts are stored. If some are invalid, the response is 400 and lists the index and reason of each.

### Previewing alerts

`POST /api/v2/alerts/dry-run` accepts the same JSON array as [alert ingestion](#receiving-alerts). Even a single alert goes in an array. The usual media type, body size, label and timestamp checks apply. Only labels affect route selection.

A successful response contains one preview per input in the same order, including repeated fingerprints. An empty array returns `[]`. A bare object or an invalid batch returns HTTP 400. The server lists all invalid entries by zero-based index using the same JSON error string as ingestion. A mixed batch produces no partial preview. Real ingestion still accepts the valid entries subject to admission checks.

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
        "groupKey": "shared/{}:{alertname=\"InstanceDown\", cluster=\"east\"}",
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
- This operation evaluates routing only. It bypasses the live cache, admission limits, publication, suppression, timers, deduplication and downstream delivery. Even an already ended alert gets a routing prediction. A match makes no promise of delivery.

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
| `team` | groups, routes, status | Exact routing team ID, `shared` for general fallback, omitted or empty for all teams. Repeating `team` returns HTTP 400 with the JSON string `"team: expected a single value"` |
| `receiver` | alerts, groups | Regular expression for a whole receiver map key, such as `slack`. Omit or leave empty to disable this filter |
| `active`, `silenced`, `inhibited` | alerts, groups | `false` leaves out alerts in that condition; default `true` |
| `muted` | groups | `false` leaves out groups whose alerts are all suppressed; default `true` |

For `/alerts/groups`, `team` and `node` must both match when supplied. A bare name matches across teams. A qualified name such as `payments/checkout` selects one node, excluding descendants. The fallback uses `shared/<name>`. Team roots only provide defaults, so `/routes` omits them.

For `/alerts`, the `receiver` filter keeps an alert if any matching node has a key that matches the expression. For `/alerts/groups` the filter checks keys on the group’s own node. Groups with empty maps remain visible when the filter is absent. A group query evaluates label filters, silences and inhibition once per fingerprint. Each route then applies its own time windows before the status filters. Groups without remaining alerts are omitted.

### Silences

Request:

```json
{
  "id": "optional, to change a silence",
  "selector": "labels.cluster == \"a\"",
  "startsAt": "2026-01-01T10:00:00Z",
  "endsAt": "2026-01-01T12:00:00Z",
  "createdBy": "sam",
  "comment": "Maintenance"
}
```

`startsAt` is optional, and an empty `id` counts as absent. The rules are in [silences](silences.md). The returned ID can differ from the one sent. To guard an edit, include `expectedUpdatedAt` copied from the original `updatedAt`. The server atomically checks the version and rejects expired records for guarded edits. Unguarded edits retain replacement behavior.

A returned silence has the same fields plus `updatedAt` and `"status": {"state": "active"}`, where the state is `pending`, `active` or `expired`.

`GET /silences` accepts `active`, `pending` and `expired`, all `true` by default. The original's `filter` compared matchers, which has no equivalent for CEL expressions, so a `filter` here gives 400. Order: active by earliest end, then pending by earliest start, then expired by latest end.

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

`GET /status?team=payments` limits `config.original` to that team's effective route tree, including the node maps and referenced time intervals. `team=shared` returns the general configuration including the fallback map. The reload report remains global. `config.teams` describes the configuration in use, including any retained, skipped or removed teams. If a later reload failed, `config.rejectedReloadErrors` contains that attempt’s diagnostics. These supersede `config.teams.errors` when displaying current failures and disappear after an accepted reload. An unknown team has no groups and returns HTTP 404 on the status endpoint. These filters do not restrict access to other teams.

## Interactions

- Alert POSTs use `App::ingest_with` so timestamps and merge decisions share one reference time. Everything else reads the current pipeline, [silences](silences.md) and the alert store.
- Used by Prometheus, [ui](ui.md) and [cli](cli.md).

## Behavior

### Errors

An error response has a JSON string as its body, as in the original, for example `"selector: line 1, column 8: unknown function"`.

| Status | Cause |
|---|---|
| 400 | Invalid JSON, parameter, selector, alert, silence or silence ID format |
| 404 | No such silence or path |
| 409 | A conditional edit refers to a changed or expired silence |
| 405 | Wrong method |
| 413 | Body larger than 10 MiB |
| 415 | `POST` without `Content-Type: application/json` |
| 500 | The store failed; details are only logged |
| 503 | Shutdown or group capacity exceeded |

If a silence request contains `matchers`, the response is 400 and explains that `selector` is required, with an example. Other unknown fields in a silence request are also an error, so that typing mistakes are noticed.

A filter that looks like an old matcher, such as `team="db"`, is not valid CEL and gives 400. The message adds a hint to use `labels.team == "db"`.

### Consistency and security

- Each request uses one `now` and one pipeline, even if a reload happens in between.
- Filters that fail at runtime for an alert leave that alert out.
- There are no CORS headers. Together with the required content type, this keeps other websites from changing silences through a user's browser.
- There is no authentication. Anyone who can reach the port can create silences.
