#!/bin/bash
# Publish signed gen fa5fe7d9 (quantum-reviewer 92ab7b1). Run only after thread-alpaca-1's go; DM tradedesk.
set -euo pipefail
R=/mnt/nas/data/code/forks/mcp_polygon/data/registry; G=$R/gens/stage-pd; GEN=fa5fe7d98ee979a12480035b4c01076c9495934e031f7b6588a2b8ea30d2ac3b
cd $R
python3 - <<'P'
import json,os
R='/mnt/nas/data/code/forks/mcp_polygon/data/registry'
a=json.load(open(f'{R}/asof_v0.json'));o=json.load(open(f'{R}/gens/stage-pd/overlays.json'))
a['datasets'].update(o)
json.dump(a,open(f'{R}/asof_v0.json.tmp','w'),indent=1,ensure_ascii=False);os.replace(f'{R}/asof_v0.json.tmp',f'{R}/asof_v0.json')
P
cp $G/registry_v0.json $R/registry_v0.json.tmp && mv $R/registry_v0.json.tmp $R/registry_v0.json
cp $R/registry_v0.json $R/gens/$GEN.json
python3 -c "import json;g=json.load(open('$R/registry_v0.json'))['generation'];assert g=='$GEN',g;print('gen ok',g[:12])"
sed -i 's#quantum-reviewer@1ffd175#quantum-reviewer@92ab7b1#' gates_r0.py; grep -c "quantum-reviewer@92ab7b1" gates_r0.py
python3 rest_endpoints.py >/dev/null
cd /mnt/nas/data/code/forks/mcp_polygon
git add data/registry/gens/$GEN.json data/registry/gens/stage-pd/stage.py data/registry/gens/stage-pd/publish.sh
git commit -q -o data/registry/registry_v0.json data/registry/asof_v0.json data/registry/gates_r0.py data/registry/rest_endpoints.json data/registry/gens/$GEN.json data/registry/gens/stage-pd/stage.py data/registry/gens/stage-pd/publish.sh -m "registry_v0 gen fa5fe7d9 LIVE: + 8 file/row entries, first asof_basis=file: lane_options_day (2e2c5c6f) + lane_options_trades (c4b8169a) D+1 12:20 ET + mtime from 11-27, pit_from 2026-11-27; borrow_est_v0_daily (aa9c5d35) D 09:50 + mtime from 11-10, pit_from 2026-11-13; panel_full (089a92d2), panel_full_dv1m (939cf0ef), panel_full_dv250k (1aa6c4b4) weekly vintage D 08:30 + mtime, pit_from 2026-11-30; regime_label_etf_trend_v1 (19f39df4) live-only, revisions unconfirmed; sec_insider_nonderiv (7394517d) avail available_at, pit_from 2026-04-02. Signed quantum-reviewer 92ab7b1; gates_r0 --licences -> 92ab7b1; rest_endpoints regenerated. Targeted gen: 470 entries byte-identical to bdd02e3f. plan:P2

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
git push -q private master 2>&1 | tail -1; git log --oneline -1 | cut -c1-60
(cd $R && timeout 1500 python3 build_catalog.py | tail -1)
