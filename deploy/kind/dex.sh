#!/bin/bash
# Called by install.sh with the cluster-specific kubeconfig.
set -euo pipefail
test "$(kubectl config current-context)" = kind-alertmanager
address=$(docker port alertmanager-worker 30000/tcp)
helm upgrade --install dex .kind/k8s-base/kind/dex -n dex --create-namespace \
    --set-string "publicURL=http://$address" \
    --set-string clients.alertmanager.name=Alertmanager \
    --set-string clients.alertmanager.callbackPath=/alertmanager/oauth2/callback \
    --wait --timeout 3m
curl -fsS --retry 30 --retry-all-errors --retry-delay 2 --max-time 5 \
    "http://$address/agenty-idp/.well-known/openid-configuration" |
    jq -e --arg issuer "http://$address/agenty-idp" '.issuer == $issuer' >/dev/null
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
# Copy only our own client credential. Keep it out of Helm values and files.
kubectl -n dex get secret dex-client-alertmanager -o json |
    jq -e '{apiVersion,kind,metadata:{name:.metadata.name},data:{"client-secret":.data["client-secret"]}}' |
    kubectl -n monitoring apply --server-side -f -
if ! kubectl -n monitoring get secret alertmanager-login >/dev/null 2>&1; then
    openssl rand -base64 24 | tr -d '\n' |
        kubectl -n monitoring create secret generic alertmanager-login --from-file=cookie-secret=/dev/stdin
fi
