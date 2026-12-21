#!/bin/bash
# Exercise MCP through the gateway, including the path rewrite to /mcp.
set -euo pipefail
endpoint="${1:-http://127.0.0.1:8081}/alertmanager/mcp"
rpc() {
    curl -fsS --max-time 8 -H 'Content-Type: application/json' \
        -H 'Accept: application/json, text/event-stream' \
        -H 'MCP-Protocol-Version: 2025-11-25' --data "$1" "$endpoint"
}
rpc '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","clientInfo":{"name":"kind-test","version":"1"},"capabilities":{}}}' |
    jq -e '.result.serverInfo.name == "alertmanager-mcp" and .result.capabilities.tools != null' >/dev/null
rpc '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null
rpc '{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}' |
    jq -e '.result.tools | all(.annotations.readOnlyHint == true) and
        (map(.name) | sort == ["get_canary","get_status","list_alert_groups","list_alerts","list_receivers","list_routes","list_silences","list_teams"])' >/dev/null

# A new pod can start before Alertmanager. Allow the scheduled retry to run.
for tool in list_teams list_routes list_alerts list_alert_groups list_silences list_receivers get_status get_canary; do
    for attempt in {1..20}; do
        response=$(rpc "$(jq -cn --arg tool "$tool" \
            '{jsonrpc:"2.0",id:3,method:"tools/call",params:{name:$tool,arguments:{}}}')")
        if jq -e '.result | .isError == false and (.structuredContent |
            .snapshotAt != null and .stale == false and .data != null)' <<< "$response" >/dev/null; then
            break
        fi
        if [[ $attempt == 20 ]]; then
            echo "No fresh MCP result for $tool" >&2
            exit 1
        fi
        sleep 4
    done
    jq -r '"MCP " + .result.structuredContent.source + " at " + .result.structuredContent.snapshotAt' <<< "$response"
done
