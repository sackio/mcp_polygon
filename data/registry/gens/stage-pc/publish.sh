#!/bin/bash
# Publish signed gen bdd02e3f (quantum-reviewer 1ffd175). Run only after thread-alpaca-1's go; DM tradedesk.
set -euo pipefail
R=/mnt/nas/data/code/forks/mcp_polygon/data/registry; G=$R/gens/stage-pc; GEN=bdd02e3f888362559636974012a7a736b764ddcad344ab1d0a13b4e6401ce65e
cd $R
python3 - <<'P'
import json,os
R='/mnt/nas/data/code/forks/mcp_polygon/data/registry'
a=json.load(open(f'{R}/asof_v0.json'));o=json.load(open(f'{R}/gens/stage-pc/overlays.json'))
a['datasets'].update(o)
json.dump(a,open(f'{R}/asof_v0.json.tmp','w'),indent=1,ensure_ascii=False);os.replace(f'{R}/asof_v0.json.tmp',f'{R}/asof_v0.json')
P
cp $G/registry_v0.json $R/registry_v0.json.tmp && mv $R/registry_v0.json.tmp $R/registry_v0.json
cp $R/registry_v0.json $R/gens/$GEN.json
python3 -c "import json;g=json.load(open('$R/registry_v0.json'))['generation'];assert g=='$GEN',g;print('gen ok',g[:12])"
sed -i 's#quantum-reviewer@b14b29f#quantum-reviewer@1ffd175#' gates_r0.py; grep -c "quantum-reviewer@1ffd175" gates_r0.py
python3 rest_endpoints.py >/dev/null
cd /mnt/nas/data/code/forks/mcp_polygon
git add data/registry/gens/$GEN.json data/registry/gens/stage-pc/stage.py data/registry/gens/stage-pc/publish.sh
git commit -q -o data/registry/registry_v0.json data/registry/asof_v0.json data/registry/gates_r0.py data/registry/rest_endpoints.json data/registry/gens/$GEN.json data/registry/gens/stage-pc/stage.py data/registry/gens/stage-pc/publish.sh -m "registry_v0 gen bdd02e3f LIVE: + borrow_rule_v1 (2766d89e, avail available_at, pit_from 2026-11-16, immutable), regime_label_factor_v1 (34ce79c3, release XNYS 1 08:45, pit_from 2026-11-13), earnings_ah_screen_pit_v1 (972e5f12, avail available_at, pit_from 2026-12-05, backfill modelled as-if-live, roster/AM-PM hindsight gap stated), insider_replay_scores (7550f226, avail available_at, pit_from 2026-10-14, file af2c44c6 tradedesk 02486df825); changed stock_day_aggs_unadj_pit_v1 (dc328bf6: unsafe_fields col date + release XNYS 1 18:00, f7776d4, code bf9bda6). Signed quantum-reviewer 1ffd175; gates_r0 --licences -> 1ffd175; rest_endpoints regenerated. Targeted gen: 465 other entries byte-identical to aad6a315 (gens/stage-pc/stage.py). plan:P3

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
git push -q private master 2>&1 | tail -1; git log --oneline -1 | cut -c1-60
(cd $R && timeout 1500 python3 build_catalog.py | tail -1)
