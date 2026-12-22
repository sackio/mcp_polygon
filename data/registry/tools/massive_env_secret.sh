#!/bin/bash
# Copy the keys massive's CronJobs use from this repo's .env (the master) into Kubernetes secret massive/massive-env, which the jobs
# mount read-only at the same path. Never prints a value; values go by stdin only (system b1a2d7a1). plan:P20
# REFRESH STEP: whenever a key in .env changes, run   data/registry/tools/massive_env_secret.sh   as the last step. Jobs use the new
# value from their next run. Until then they keep the OLD key. `--check` changes nothing and exits 1 if the secret is behind .env.
# A job that needs another key: add its name to KEYS, then run this.
set -euo pipefail
F=/mnt/nas/data/code/forks/mcp_polygon/.env
KEYS='POLYGON_API_KEY POLYGON_S3_ACCESS_KEY POLYGON_S3_SECRET_KEY POLYGON_S3_ENDPOINT POLYGON_S3_BUCKET QF_MONGO_URI ALPHAVANTAGE_API_KEY COURTLISTENER_TOKEN'
K=(kubectl --kubeconfig=/mnt/nas/data/code/server_admin/k8s-credentials/clusters/barn-cluster.yaml --request-timeout=20s -n massive)
die() { echo "massive_env_secret: FAILED: $*" >&2; exit 1; }
RE="^(${KEYS// /|})=.+"
for k in $KEYS; do [ "$(grep -cE "^$k=.+" "$F")" = 1 ] || die "expected one $k line in $F; secret not changed"; done
same() { local a b; a=$(grep -E "$RE" "$F" | sha256sum); b=$("${K[@]}" get secret massive-env -o jsonpath='{.data.\.env}' | base64 -d | sha256sum); [ "$a" = "$b" ]; }
if [ "${1:-}" = --check ]; then same || die "secret massive/massive-env is behind $F; run this script without --check"; echo "massive_env_secret: matches"; exit 0; fi
grep -E "$RE" "$F" | "${K[@]}" create secret generic massive-env --from-file=.env=/dev/stdin --dry-run=client -o yaml \
  | "${K[@]}" apply --server-side --force-conflicts -f - >/dev/null
same || die "the secret does not match $F"
echo "massive_env_secret: secret massive/massive-env matches $F; jobs use it from their next run"
