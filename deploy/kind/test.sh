#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
export KUBECONFIG="$PWD/.kind/kubeconfig"
test "$(kubectl config current-context)" = kind-alertmanager
address=$(docker port alertmanager-worker 30000/tcp)
url="http://$address"
curl -fsS "$url/prometheus/api/v1/alertmanagers" | jq -e '
    [.data.activeAlertmanagers[].url] == ["http://rust-alertmanager.monitoring.svc:9093/alertmanager/api/v2/alerts"]
' >/dev/null
# Public views and alert ingestion work without a session. Writes stay protected.
api="$url/alertmanager/api/v2"
for path in alerts alerts/groups silences receivers teams routes status; do
    test "$(curl -sS -o /dev/null -w '%{http_code}' "$api/$path")" = 200
done
test "$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$api/silences")" = 401
test "$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$url/alertmanager/-/reload")" = 404
test "$(curl -sS -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' -d '[]' "$api/alerts")" = 200
test "$(curl -sS -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' -d '[]' "$api/alerts/dry-run")" = 200
bash deploy/kind/test-config.sh monitoring "$api"
bash deploy/kind/test-mcp.sh "$url"
topic=alertmanager.notifications
kafka() {
    kubectl -n monitoring exec kafka-0 -- "/opt/kafka/bin/kafka-$1.sh" \
        --bootstrap-server localhost:9092 --topic "$topic" "${@:2}"
}
offsets() {
    kafka get-offsets --time latest | jq -Rn '[inputs | split(":") | {key: .[1], value: (.[2]|tonumber)}] | from_entries'
}
start=$(offsets)
# kube-state-metrics exposes the temporary ConfigMap to the Prometheus rule.
name=$(kubectl -n monitoring create -f - -o jsonpath='{.metadata.name}' <<'YAML'
apiVersion: v1
kind: ConfigMap
metadata:
  generateName: am-smoke-
YAML
)
trap 'kubectl -n monitoring delete configmap "$name" --ignore-not-found' EXIT
echo "Waiting for Prometheus to send $name to Rust Alertmanager"
for attempt in {1..36}; do
    if curl -fsS "$api/alerts" | jq -e --arg name "$name" \
        'any(.[]; .labels.configmap == $name and .labels.alertname == "AlertmanagerKindTest")' >/dev/null; then
        break
    fi
    if [[ $attempt == 36 ]]; then
        echo "Prometheus alert did not arrive" >&2
        exit 1
    fi
    sleep 5
done
# Read only the records appended during this run, even on a reused cluster.
for attempt in {1..10}; do
    sleep 5
    end=$(offsets)
    while read -r partition offset count; do
        if kafka console-consumer --property print.key=true --partition "$partition" \
            --offset "$offset" --max-messages "$count" --timeout-ms 10000 |
            jq -Rne --arg name "$name" '
                [inputs | capture("^(?<key>[^\\t]+)\\t(?<json>.*)$") | .key as $key | .json | fromjson |
                .commonLabels as $common |
                select(.version == 4 and (.epoch | type == "string") and
                       (.sequence | type == "number" and . > 0) and (has("id") | not) and
                       .firingCount >= 1 and .truncatedAlerts == 0 and .groupKey == $key and .team == "payments" and .node == "checkout" and
                       .status == "firing" and .receivers.pagerduty == "payments" and
                       any(.alerts[]; ($common + .labels).configmap == $name)) |
                {epoch, sequence, groupKey, status, team, node, receivers}] | .[0] // empty
            '; then
            exit 0
        fi
    done < <(jq -r --argjson start "$start" '
        to_entries[] | select(.value > $start[.key]) |
        [.key, $start[.key], .value - $start[.key]] | @tsv
    ' <<< "$end")
    start=$end
done
echo "No matching Kafka record for $name" >&2
exit 1
