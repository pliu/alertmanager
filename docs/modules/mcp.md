# Alertmanager MCP server

`alertmanager-mcp` is a separate read-only [Streamable HTTP](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports) server. It uses the [Rust MCP SDK](https://github.com/modelcontextprotocol/rust-sdk) for discovery, JSON schemas, tool calls and transport. Agents query in-memory snapshots of the existing HTTP endpoints. Alertmanager, the CLI and the canary do not serve MCP.

## Connect

The [kind deployment](../../deploy/kind/README.md) exposes `http://127.0.0.1:8081/alertmanager/mcp`. Use the configured host port if you changed it. The in-cluster URL is `http://alertmanager-mcp.monitoring.svc:9096/mcp`. To register the local endpoint in Codex, run

```sh
codex mcp add alertmanager --url http://127.0.0.1:8081/alertmanager/mcp
```

For a standalone Alertmanager on port 9093, start the server separately and point your client to `http://127.0.0.1:9096/mcp`.

```sh
cargo run --locked --bin alertmanager-mcp -- --alertmanager-url http://127.0.0.1:9093
```

Base URLs may include a path prefix. The poller appends `/api/v2` and a fixed endpoint. To include the verifier, supply `--canary-url` with its base URL including the `/alertmanager` prefix. The server binds to loopback by default, accepts loopback Host values plus any repeated `--allowed-host` entries and rejects requests with a browser Origin header.

This development service has no authentication or per-team authorization. All clients can read all cached teams. Treat alert text, silence comments and URLs as untrusted data. MCP limits apply only to MCP traffic. Clients with access to the ordinary REST API can query it directly. The chart leaves network access unchanged.

## Tools

Start with `list_teams` and `list_routes`. To investigate a suppressed notification, call `list_alert_groups` with its team and node, find the alert's `status.silencedBy`, then pass each ID to `list_silences`. The [API reference](api.md) describes the underlying fields.

| Tool | Example arguments | Refresh interval |
|---|---|---|
| `list_alerts` | `{"labels":{"severity":"critical"},"state":"active"}` | 5 s |
| `list_alert_groups` | `{"team":"payments","node":"checkout","receiver":"slack"}` | 5 s |
| `list_silences` | `{"team":"payments","state":"pending"}` | 15 s |
| `list_teams` | `{}` | 60 s |
| `list_routes` | `{"limit":20}` | 60 s |
| `list_receivers` | `{}` | 60 s |
| `get_status` | `{"include_config":true}` includes redacted effective YAML | 30 s |
| `get_canary` | `{"scenario":"grouping","cycles":2}` | 10 s when configured |

Alert queries use exact matches on fingerprint, receiver key, state and up to 16 labels. Synthetic alerts are hidden unless `include_synthetic` is true. Groups return matching members in pages of 16 by default. Set `member_limit` from 1 to 50. To continue within a group, pass its `groupKey` as `group_key` and its `nextMemberOffset` as `member_offset`, using the same filters and resetting the outer offset. `alertCount` counts the entire group, including synthetic alerts. `matchingAlertCount` counts members that pass the filters. Use team `shared` for the fallback. Omit state to include all states. Agents cannot pass arbitrary URLs, CEL, regular expressions or headers. There are no tools for ingestion, editing silences, routing previews or forcing refreshes.

`list_alerts` reports global state and all receiver keys for the fingerprint. Its receiver filter tests membership only. An alert can remain active globally while silenced on the pager route. Use `list_alert_groups` for that decision. Each returned member carries the status and receiver keys of its group’s route. The fields `data.statusScope` and `data.receiverScope` identify these results as `global` or `route`.

Each successful call returns `source`, `snapshotAt` (UTC fetch start), `stale` and `data`. List tools return `data.items` and `data.nextOffset`. Start at zero and pass the next offset with the same filters until it is null. Pages default to 50 items and allow 1–200. They may end earlier to fit the byte budget. An oversized single item returns an error. Snapshots refresh independently, including between pages. Compare timestamps before combining results.

## Alert and group snapshots

Versioned NDJSON streams share an `x-alertmanager-snapshot-v1` process UUID. The alert stream supplies `snapshotRevision`, and the group stream supplies `memberRevisions` in fingerprint order. MCP omits mismatched members and reports a partial result until the poller catches up. Legacy unversioned streams can still join by fingerprint alone. Check `data.revisionChecked` before relying on revision consistency.

For group results, `data.membersPartial` indicates an incomplete alert cache or join. Both `partial` and the compatibility alias `data.partial` also cover a truncated group cache. An empty partial result cannot establish that an alert is absent.

The poller reads [newline-delimited JSON](api.md#paging-alerts-and-groups) and stores each alert once. The alert index maps a fingerprint to its full JSON record. A group stores its routing metadata, every member fingerprint and the suppression status of each suppressed member. A query joins these records in memory and filters before paging. A member can be active on one route and suppressed on another. Tool calls never fetch more data from Alertmanager.

The default encoded data budgets are **128 MiB for alerts** and **32 MiB for groups**. Set `--alerts-cache-mib` or `--groups-cache-mib` to tune them. These budgets exclude indexes, in-flight refreshes and snapshots held by readers. Other endpoints and older servers returning a regular JSON array retain the 2 MiB response limit.

For streamed snapshots, check `snapshotCached` against `snapshotTotal` and inspect `partial`. When a budget is reached the poller publishes only complete rows that fit. A truncated transfer below the budget fails the refresh. Group results also include `data.alertsSnapshotAt` and `data.alertsStale` because the two sources refresh independently. A missing alert reference or incomplete alert cache makes group results partial. A partial response includes a warning. Missing matches are inconclusive even when `nextOffset` is null.

## Load and failure behavior

- The single replica runs one poller with one request in flight. Each GET has a three-second timeout. Redirects are disabled. The next fetch is scheduled from completion. Failed sources back off independently to a maximum delay of 60 seconds. More replicas multiply this traffic.
- A failed refresh retains the last good snapshot. Failed refreshes and snapshots older than their interval plus three seconds are marked stale. Missing data or a snapshot at least two minutes old produces a tool error. Readiness at `/-/ready` checks the MCP listener. Tools can report unavailable data during startup.
- The process admits four concurrent HTTP requests with 20 requests per second and a burst of 20. Excess requests receive HTTP 429 with `Retry-After: 1`. The HTTP budget is five seconds, 16 KiB per request and 256 KiB per response. A tool has one second to query the cache. CPU work holds a worker permit until it exits even if the caller times out. No tool waits for an upstream refresh.
- The kind pod is limited to 500 millicores and 512 MiB of memory. Allow headroom for previous snapshots during a refresh. Check memory use after changing the budgets. Inspect `kubectl --kubeconfig .kind/kubeconfig -n monitoring logs deploy/alertmanager-mcp` for failed refreshes.
