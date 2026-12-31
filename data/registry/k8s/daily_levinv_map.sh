#!/bin/bash
# Daily run of levinv_map_pit_v1 (CronJob massive-levinv-map, 10:00 ET): build beside the published file, move it in only before
# 10:30 ET (LEVMAP_CUT, HHMM). quantum-data's check on landed rows ends at 11:00, so a later file would hold rows a replay serves before
# live had them (quantum-data a37489f7, quantum-reviewer fae3c43). Late or refused: exit non-zero, the published file is not touched.
# Usage: daily_levinv_map.sh [ASOF_DIR [REFDATA_DIR]]
set -uo pipefail
B=$(cd "$(dirname "$0")/.." && pwd); A=${1:-/mnt/db/quantum/qf-data/asof}; O=${2:-/mnt/nas/data/code/forks/mcp_polygon/data/refdata}
N=levinv_map_pit_v1.parquet; W=$O/.staging_levinv_map; CUT=${LEVMAP_CUT:-1030}
late() { local t; t=$(TZ=America/New_York date +%H%M) || return 0; ! [ "$((10#$t))" -lt "$((10#$CUT))" ]; }
# before 07:30 ET (LEVMAP_OPEN) nothing starts either: that check takes rows already stored at 07:30 as known (quantum-reviewer e577375f)
t=$(TZ=America/New_York date +%H%M) && [ "$((10#$t))" -ge "$((10#${LEVMAP_OPEN:-0730}))" ] || { echo "EARLY: $(TZ=America/New_York date +%T) ET, nothing starts before ${LEVMAP_OPEN:-0730}"; exit 3; }
late && { echo "LATE: $(TZ=America/New_York date +%T) ET, nothing is published after $CUT"; exit 3; }
mkdir -p "$W" || exit 1
# the builder writes $W/$N by rename; a file left by an earlier day must never be the one moved in
[ ! -e "$W/$N" ] || mv -f "$W/$N" "$W/$N.earlier" || exit 1
timeout 1500 nice -n 19 python3 "$B/builders/levinv_map_pit_v1.py" --asof "$A" --prev "$O/$N" --out-dir "$W" || { rc=$?; echo "BUILD FAILED rc=$rc: published file kept"; exit $rc; }
[ -s "$W/$N" ] || { echo "NO NEW FILE in $W: published file kept"; exit 4; }
late && { echo "LATE: built, but it is $(TZ=America/New_York date +%T) ET, past $CUT: published file kept"; exit 3; }
mv -f "$W/$N" "$O/$N" || exit 1
echo "published $(TZ=America/New_York date +%T) ET $(sha256sum "$O/$N")"
