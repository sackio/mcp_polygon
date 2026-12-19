#!/bin/bash
# Copy RAPIDAPI_PROXY_SECRET from apis' file (the master) into Kubernetes secret massive/apis-proxy-key, which massive's jobs mount at
# the same path. apis runs this as the last step of changing the key (2ec9d318). Never prints the value. Safe to run again.
set -euo pipefail
F=/mnt/nas/data/code/apis/jobs-api/.env.secret
K=(kubectl --kubeconfig=/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml --request-timeout=20s -n massive)
[ "$(grep -cE '^RAPIDAPI_PROXY_SECRET=.+' "$F")" = 1 ] || { echo "apis_key_secret: FAILED: expected one RAPIDAPI_PROXY_SECRET line in $F; secret not changed" >&2; exit 1; }
grep -E '^RAPIDAPI_PROXY_SECRET=.+' "$F" | "${K[@]}" create secret generic apis-proxy-key --from-file=.env.secret=/dev/stdin --dry-run=client -o yaml \
  | "${K[@]}" apply --server-side --force-conflicts -f - >/dev/null
a=$(grep -E '^RAPIDAPI_PROXY_SECRET=.+' "$F" | sha256sum); b=$("${K[@]}" get secret apis-proxy-key -o jsonpath='{.data.\.env\.secret}' | base64 -d | sha256sum)
[ "$a" = "$b" ] || { echo "apis_key_secret: FAILED: the secret does not match $F" >&2; exit 1; }
echo "apis_key_secret: secret massive/apis-proxy-key matches $F; jobs use it from their next run"
