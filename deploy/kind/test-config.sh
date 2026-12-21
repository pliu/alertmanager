#!/bin/bash
# Called by test.sh with the cluster-specific kubeconfig.
set -euo pipefail
namespace=$1
api=$2
pod_identity() {
    kubectl -n "$namespace" get pod rust-alertmanager-0 -o json |
        jq -ce '[.metadata.uid, .status.containerStatuses[].containerID, .status.initContainerStatuses[].containerID]'
}
before=$(pod_identity)
team="loader-test-$RANDOM-$RANDOM"
config() {
    cat <<YAML
apiVersion: v1
kind: ConfigMap
metadata:
  name: $team
  labels:
    alertmanager-config: rust-alertmanager
data:
  team-$team.yml: |
    route:
      name: root
      routes:
        - name: $1
          selector: 'false'
          receivers: {slack: test}
YAML
}
wait_for_route() {
    for attempt in {1..30}; do
        if curl -fsS "$api/routes" | jq -e --arg prefix "$team/" --arg node "$1" '
            map(select(startswith($prefix))) == (if $node == "" then [] else [$prefix + $node] end)
        ' >/dev/null; then
            return
        fi
        sleep 1
    done
    echo "Timed out waiting for $team routes after change to '$1'" >&2
    exit 1
}
config first | kubectl -n "$namespace" create -f -
trap 'kubectl -n "$namespace" delete configmap "$team" --ignore-not-found' EXIT
wait_for_route first
config second | kubectl -n "$namespace" replace -f -
wait_for_route second
kubectl -n "$namespace" delete configmap "$team"
trap - EXIT
wait_for_route ""
test "$(pod_identity)" = "$before"
echo "Team add, edit and removal passed without a restart"
