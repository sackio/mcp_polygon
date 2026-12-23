#!/usr/bin/env bash
# Publish a staged gen in one call (massive 12-07; replaces the hand-run sequence).
# Usage: gens/publish_gen.sh <stage-dir-name> <reviewer-sha|-> "<commit message>"
#   reviewer-sha '-' = serving-only gen (no entry hash moved; refuses if entries_to_sign.tsv lists any).
# Needs QF_PIPELINE. Checks entity gate, copies registry, captures moved entries, archives gens/<G12>.json, rest_endpoints, pins gates_r0, commits -o, pushes private.
set -euo pipefail
cd "$(dirname "$0")/.."
ST="gens/$1"; REV="${2#quantum-reviewer@}"; MSG="$3"; : "${QF_PIPELINE:?}"
[ "$REV" = "-" ] || [[ "$REV" =~ ^[0-9a-f]{7,40}$ ]] || { echo "REFUSED: reviewer sha must be hex (got $2)"; exit 1; }
[ -f "$ST/registry_v0.json" ] || { echo "REFUSED: $ST/registry_v0.json missing"; exit 1; }
moved=$(tail -n +2 "$ST/entries_to_sign.tsv" | grep -c . || true)
if [ "$REV" = "-" ] && [ "$moved" -gt 0 ]; then echo "REFUSED: $moved entry hashes move; needs a reviewer sha"; exit 1; fi
python3 gens/check_entity.py "$ST/registry_v0.json" | tail -1
G=$(python3 -c "import json;print(json.load(open('$ST/registry_v0.json'))['generation'][:12])")
cp "$ST/registry_v0.json" registry_v0.json.tmp && mv registry_v0.json.tmp registry_v0.json
cp registry_v0.json "gens/$G.json"
G64=$(python3 -c "import json;print(json.load(open('registry_v0.json'))['generation'])")
cp registry_v0.json "gens/$G64.json"   # visible.py REGISTRY_GEN reads gens/<64 hex>.json (quantum-data 12-10)
# capture every moved entry in the same step: load(name, asof=now) serves the newest capture, so a gen whose bytes are not
# captured is live in the registry and invisible to every book (navigator dad4afcf, tradedesk/p1mf 12-08)
CAP=$(tail -n +2 "$ST/entries_to_sign.tsv" | cut -f1 | paste -sd, -)
if [ -n "$CAP" ]; then SNAP_ONLY="$CAP" SNAP_GAP_H=0 python3 snapshot_inplace.py | tail -1; fi
python3 rest_endpoints.py | tail -1
FILES=(registry_v0.json rest_endpoints.json "gens/$G.json" "gens/$G64.json")
if [ "$REV" != "-" ]; then
  sed -i -E "s#(--licences', default='/mnt/nas/data/code/quantum-reviewer@)[0-9a-f]+'#\1$REV'#" gates_r0.py
  grep -q "quantum-reviewer@$REV'" gates_r0.py || { echo "REFUSED: gates_r0 pin not applied"; exit 1; }
  FILES+=(gates_r0.py)
fi
for f in "$ST"/patch.py "$ST"/entries_to_sign.tsv; do [ -f "$f" ] && FILES+=("$f"); done
git add "${FILES[@]}"
git commit -q -o "${FILES[@]}" -m "registry gen $G LIVE ($1${REV:+, }$([ "$REV" = "-" ] && echo serving-only || echo signed quantum-reviewer@$REV)): $MSG plan:P20

Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>"
git push -q private master
echo "LIVE $G $(git log --oneline -1 | cut -c1-7)"
