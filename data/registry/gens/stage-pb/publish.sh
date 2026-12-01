#!/bin/bash
# Publish signed gen aad6a315 (quantum-reviewer b14b29f). Run only after thread-alpaca-1's go; DM tradedesk.
set -euo pipefail
R=/mnt/nas/data/code/forks/mcp_polygon/data/registry; G=$R/gens/stage-pb; GEN=aad6a315b9ce0ef76ebc6f5cc72efbe0b9d4ce999a6079a7688a596bd4224d3f
cd $R
python3 - <<'P'
import json,os
R='/mnt/nas/data/code/forks/mcp_polygon/data/registry'
a=json.load(open(f'{R}/asof_v0.json'));d=a['datasets'];m=json.load(open(f'{R}/meta.json'));md=m.get('datasets',m)
o=json.load(open(f'{R}/gens/stage-pb/overlays.json'))
for k,v in o.pop('_meta_stamping').items(): md[k].update(v)
for k,v in o.items(): d[k]=v
for p,ob in ((f'{R}/asof_v0.json',a),(f'{R}/meta.json',m)):
    json.dump(ob,open(p+'.tmp','w'),indent=1,ensure_ascii=False);os.replace(p+'.tmp',p)
P
cp $G/registry_v0.json $R/registry_v0.json.tmp && mv $R/registry_v0.json.tmp $R/registry_v0.json
cp $R/registry_v0.json $R/gens/$GEN.json
python3 -c "import json;g=json.load(open('$R/registry_v0.json'))['generation'];assert g=='$GEN',g;print('gen ok',g[:12])"
sed -i 's#quantum-reviewer@e60d581#quantum-reviewer@b14b29f#' gates_r0.py; grep -c "quantum-reviewer@b14b29f" gates_r0.py
python3 rest_endpoints.py >/dev/null
python3 -c "import json;r=json.load(open('rest_endpoints.json'));it=r if isinstance(r,list) else r.get('endpoints',r);it=it.values() if isinstance(it,dict) else it;print([x for x in it if x.get('rule_id')=='quotes_v3'])"
timeout 1500 python3 build_catalog.py | tail -1
cd /mnt/nas/data/code/forks/mcp_polygon
git add data/registry/gens/$GEN.json
git commit -q -o data/registry/registry_v0.json data/registry/asof_v0.json data/registry/gates_r0.py data/registry/rest_endpoints.json data/registry/gens/$GEN.json -m "registry_v0 gen aad6a315 LIVE: + earnings_event_bars_events (avail available_at, event_time announce_ts, immutable, pit_from 2014-06-03; provenance: vendor's final record, not for pre-announcement scheduling; DATA PASS quantum-reviewer e12bd96) and massive_rest_stock_quotes pit_from 2015-01-02, modes live+replay (quotes_v3 served by rest_proxy/stock_quotes.py @6635014: visible at sip_timestamp + 1 s, MODELLED provisional). Signed quantum-reviewer b14b29f; gates_r0 --licences -> b14b29f; rest_endpoints regenerated. tradedesk/p1i2 (agents281-c) plan:P3

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
git push -q private master 2>&1 | tail -1; git log --oneline -1 | cut -c1-60
