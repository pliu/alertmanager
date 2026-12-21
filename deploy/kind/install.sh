#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
export KUBECONFIG="$PWD/.kind/kubeconfig"
test "$(kubectl config current-context)" = kind-alertmanager
address=$(docker port alertmanager-worker 30000/tcp)
base=.kind/k8s-base
bash deploy/kind/dex.sh
repo=localhost:5001/alertmanager-rust
docker build -t "$repo:dev" .
docker build --target kind-config --output type=local,dest=.kind/projected .
id=$(docker image inspect "$repo:dev" --format '{{.Id}}')
image="$repo:${id#sha256:}"
docker tag "$repo:dev" "$image"
docker push "$image"

helm upgrade --install alertmanager deploy/kind/chart -n monitoring --create-namespace \
    --set-string "image=$image" --set-string "externalURL=http://$address/alertmanager/" \
    -f .kind/projected/values.json --wait --timeout 5m
kubectl -n monitoring exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic alertmanager.notifications --partitions 3 --replication-factor 1

helm upgrade --install prometheus oci://ghcr.io/prometheus-community/charts/prometheus \
    --version 31.2.0 -n monitoring --wait --timeout 5m \
    -f "$base/kind/monitoring/values.yaml" -f deploy/kind/prometheus.yaml \
    --set-string "server.baseURL=http://$address/prometheus"
for path in alertmanager prometheus; do
    curl -fsS --retry 30 --retry-all-errors --max-time 5 --retry-delay 2 "http://$address/$path/-/ready"
    printf '\n%s: http://%s/%s/\n' "$path" "$address" "$path"
done
