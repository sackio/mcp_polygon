#!/bin/bash
# Run ON server4: copy the code from the NAS to server4 NVMe, then (re)start the named services. MCP restart = fleet outage: announce first.
#   deploy_server4.sh sync              copy only
#   deploy_server4.sh mcp_polygon|rest_proxy ...   copy, then `docker compose up -d --no-deps --force-recreate`
set -euo pipefail
R=/mnt/nas/data/code/forks/mcp_polygon; Q=/mnt/nas/data/code/quantum-feed/crates/qf-data/pipeline; L=/var/snap/docker/common/sites-b/apps/massive
cd "$R"; mkdir -p "$L/app/data" "$L/app/.cache" "$L/qf-pipeline"
git ls-files -z -- . ':!data' | rsync -a --from0 --files-from=- --bwlimit=5000 ./ "$L/app/"
cd "$Q"; git ls-files -z -- . ':!tests' | rsync -a --from0 --files-from=- --bwlimit=5000 ./ "$L/qf-pipeline/"
cd "$R"; test -s "$L/app/run_server_host.py" && test -s "$L/app/rest_proxy/proxy.py" && test -s "$L/qf-pipeline/qfdata/paths.py"
(git rev-parse HEAD; git -C "$Q" rev-parse HEAD; git status --porcelain -- . ':!data') > "$L/DEPLOYED"
[ "${1:-}" = sync ] && { echo "synced to $L"; exit 0; }
[ $# -gt 0 ] || exit 0
docker compose up -d --no-deps --force-recreate "$@" || true
for x in "$@"; do   # 12-19: the bind mount failed once with ENOMEM (server4 swap full) and left the service down
  id=$(docker compose ps -aq "$x"); for i in 1 2 3 4 5 6; do [ "$(docker inspect -f '{{.State.Running}}' "$id")" = true ] && break; sleep 5; docker start "$id" || true; done
  [ "$(docker inspect -f '{{.State.Running}}' "$id")" = true ] || { echo "ALERT $x is DOWN"; exit 1; }; echo "$x running"
done
