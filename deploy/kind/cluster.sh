#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."

# Use the base's two-node layout, registry mirrors and gateway. The upstream
# kind_cluster target also switches ~/.kube/config, so render it separately.
base=.kind/k8s-base
revision=9216fd1c642db732cc287ba0acc35b501226c4c5
mkdir -p .kind
if [ ! -d "$base/.git" ]; then
    git clone --no-checkout git@github.com:pliu/k8s-base.git "$base"
fi
if ! git -C "$base" cat-file -e "$revision^{commit}" 2>/dev/null; then
    git -C "$base" fetch origin "$revision"
fi
git -C "$base" checkout --quiet --detach "$revision"
export KUBECONFIG="$PWD/.kind/kubeconfig"
export HTTP_PORT="${HTTP_PORT:-8081}"
unset HOST_DIR
make -s -C "$base" kind_config > .kind/cluster.yaml
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -qx alertmanager; then
    kind export kubeconfig --name alertmanager --kubeconfig "$KUBECONFIG"
else
    kind create cluster --name alertmanager --config .kind/cluster.yaml --kubeconfig "$KUBECONFIG" --wait 5m
fi
address=$(docker port alertmanager-worker 30000/tcp)
if [ "$address" != "127.0.0.1:$HTTP_PORT" ]; then
    echo "Existing cluster uses $address. Set HTTP_PORT to its mapped port." >&2
    exit 1
fi
make -C "$base" -o kind_cluster envoy_apply CLUSTER_NAME=alertmanager KIND_KUBECONFIG="$KUBECONFIG"
