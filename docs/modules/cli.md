# CLI

## Responsibility

The `amtool` command-line tool, to query alerts, manage silences and check configuration files.

The CLI does not perform an interactive Dex login. All queries, `alert add` and offline commands work with the kind setup. Sign in through the UI to manage silences there.

## Interface

```text
amtool [--url URL] [--output simple|json] [--timeout 30s] <command>

amtool alert query [SELECTOR] [--team TEAM] [--receiver REGEX] [--silenced] [--inhibited]
amtool alert add NAME=VALUE... [--annotation NAME=VALUE]... [--start TIME] [--end TIME] [--generator-url URL]

amtool silence query [--team TEAM] [--pending] [--expired] [--created-by NAME] [--quiet]
amtool silence add --team TEAM SELECTOR --comment TEXT [--duration 1h] [--start TIME] [--end TIME] [--author NAME]
amtool silence update ID [--duration D] [--end TIME] [--comment TEXT]
amtool silence expire ID...

amtool check-config FILE...
amtool config show
amtool config routes test --config-file FILE NAME=VALUE...
amtool status
```

The server URL comes from `--url`, else the environment variable `ALERTMANAGER_URL`, else `http://localhost:9093`. It may have a path, to which `/api/v2` is added.

| Exit code | Meaning |
|---|---|
| 0 | Success |
| 1 | The server, a selector or a configuration file reported an error |
| 2 | Wrong usage |

## Interactions

- Uses [api](api.md) over HTTP.
- `check-config` and `config routes test` work without a server and use [config](config.md) and [dispatch](dispatch.md) directly. `check-config` validates configuration without publishing any events.

## Behavior

### Output

`simple` prints aligned columns to standard output. `json` prints what the API returned, as indented JSON. Errors and notes go to standard error. An empty result prints nothing, or `[]` as JSON, and is a success.

### Alerts

- `alert query` shows alerts that are not suppressed. `--silenced` and `--inhibited` add those alerts.
- The columns are alert name, start time, state and `summary` annotation.
- `alert add` takes labels as `NAME=VALUE`, split at the first `=`. Values are literal and not quoted.

### Silences

- `--team` selects a configured team or `shared` for the general fallback. A silence requires exactly one owner. Updating keeps that owner. Queries without this flag include all teams.
- `silence query` shows active silences. `--pending` and `--expired` add those. `--created-by` is applied by the tool and must match exactly. `--quiet` prints only IDs, for use with `silence expire`.
- `silence add` prints the new ID. `--duration` (default `1h`) counts from the start time and cannot be used with `--end`. The author is `--author`, else the environment variable `USER`. If both are missing, this is a usage error.
- `silence update` gets the silence, changes the given values and sends it back. `--duration` counts from now, or from the start of a pending silence. The ID stays the same. An expired silence cannot be updated, and the tool says to create a new one.
- `silence expire` handles all IDs, reports each failure, and exits with 1 if any failed.
- Times are RFC 3339.

Selectors contain quotes, so the help text has examples for the shell:

```sh
amtool silence add --team payments 'labels.cluster == "a" && labels.severity != "critical"' --comment "Upgrade" --duration 2h
```

### Configuration

- `check-config` prints, for each file, either the number of routes, distinct receiver map keys and inhibition rules, or all problems with their paths. Warnings are printed but do not change the exit code.
- `config show` prints the server's redacted configuration.
- `config routes test` accepts one label set as `NAME=VALUE` arguments. It uses the same predictor as the [dry-run API](api.md#previewing-alerts). Local files must pass strict validation. The running server may have retained an older team during a partial reload.
- The default table lists team, receiver map, node, grouping labels, group key and route ID in match order. General fallback is labeled `(general)`. Runtime selector errors appear on standard error and evaluation continues with other branches.
- `--output json` prints a one-element array in the dry-run response format, including `fingerprint`, `groups` and `selectorErrors`. This replaces the previous table printed in JSON mode. For CI, assert that `selectorErrors` is empty and compare the groups with expected values. A runtime error on an individual branch leaves the command successful, just as a dry run returns HTTP 200. Invalid configuration or labels fail the command.
