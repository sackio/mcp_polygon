#!/bin/bash
# Publish signed gen f396fc32 (quantum-reviewer@7bc1036). Run only after thread-alpaca-1's go.
set -euo pipefail
R=/mnt/nas/data/code/forks/mcp_polygon/data/registry; G=$R/gens/stage-pa8e; GEN=ac2d6a4329b1114a464563b25de4e87c5b25817941e4f673a2d65755ee5e5341
cd $R
python3 - <<'P'
import json,os
R='/mnt/nas/data/code/forks/mcp_polygon/data/registry'
XNYS={'calendar':'XNYS','bdays':1,'at':'14:55:59'}
SCHED='Mon-Fri 14:55:59 America/New_York (session D visible at the next NYSE session; holidays and unscheduled closures skipped)'
a=json.load(open(f'{R}/asof_v0.json'));d=a['datasets'];m=json.load(open(f'{R}/meta.json'));md=m.get('datasets',m)
u=d['stock_day_aggs_unadj'];u['stamping']['release']=dict(XNYS);u['frontier']={'kind':'schedule','schedule':SCHED}
if 'bf3515f4' not in u['_note']:
    u['_note']='Release next NYSE session after D at 14:55:59 ET (quantum-navigator 11-29 bf3515f4, quantum-data qd-sda-dry2; overrides quantum-reviewer dbc274e9 D+2 03:45; signed quantum-reviewer@e60d581, provisional until 20 @final sessions in landing_log.tsv). '+u['_note'].split(' Release D+2')[0]
d.setdefault('stock_day_aggs_adj',{})['frontier']={'kind':'schedule','schedule':SCHED+'; file rebuilt by CronJob massive-build-stock-day-aggs-adj 01:45 Tue-Sat'}
md['stock_day_aggs_adj']['release']=dict(XNYS);md['etf_total_return_daily_v1']['release']=dict(XNYS)
n=d['pit_volume_v1']['_note']
if '612d1f72' not in n: d['pit_volume_v1']['_note']=n.replace('8769b7e1b94a42a6cbadfbd55c50dd8219bb4a56eed9381e56a6e1666df2c221','612d1f72a5529747603bba2016995709bacb8dd889cd70c1163d64fae2aebb8d')+' Updated 11-29 12:27Z after the null-ticker retraction (quantum-data e11198b7).'
o=json.load(open(f'{R}/gens/stage-pa9/overlays.json'))
for k in ('sec_filing_events_v2','sec_nt_live_v1','ibkr_shortable_vintages'): d[k]=o[k]
md['ibkr_shortable_vintages']['latest_per']=['sym','con']
for k in ('stock_spread_daily_v1','stock_spread_daily_v2'): md[k]['derivable_col']='derivable_at'
d['stock_spread_daily_v1']['stamping']['derivable_col']='derivable_at'
d['fomc_calendar_v3_pit']={k:v for k,v in json.load(open(R+'/gens/stage-pa8e/fomc_calendar_v3_pit.overlay.json'))['fomc_calendar_v3_pit'].items()}
for p,o in ((f'{R}/asof_v0.json',a),(f'{R}/meta.json',m)):
    json.dump(o,open(p+'.tmp','w'),indent=1,ensure_ascii=False);os.replace(p+'.tmp',p)
P
cp $G/registry_v0.json $R/registry_v0.json.tmp && mv $R/registry_v0.json.tmp $R/registry_v0.json
cp $R/registry_v0.json $R/gens/$GEN.json
python3 -c "import json;g=json.load(open('$R/registry_v0.json'))['generation'];assert g=='$GEN',g;print('gen ok',g[:12])"
sed -i 's#quantum-reviewer@819dfa4#quantum-reviewer@e60d581#' gates_r0.py; grep -n "quantum-reviewer@e60d581" gates_r0.py
python3 rest_endpoints.py >/dev/null
timeout 1500 python3 build_catalog.py | tail -1
python3 -c "
import visible,pandas as pd
for n in ('stock_day_aggs_adj','etf_total_return_daily_v1'): print(n,list(visible.visible_at(n,pd.DataFrame({'date':['2025-07-03']}))))"
cd /mnt/nas/data/code/forks/mcp_polygon
git add data/registry/gens/$GEN.json
git commit -q -o data/registry/registry_v0.json data/registry/asof_v0.json data/registry/gates_r0.py data/registry/rest_endpoints.json data/registry/gens/$GEN.json -m "registry_v0 gen ac2d6a43 LIVE (massive/pa8 restaged + 4 entries + fomc_calendar_v3_pit + spread derivable_col): stock_day_aggs_unadj/adj + etf_total_return_daily_v1 release next NYSE session 14:55:59 ET (calendar XNYS, quantum-navigator bf3515f4, overrides dbc274e9; provisional until 20 @final sessions logged), frontier schedules (p67), +310 capture entries (capture_entries.py), +fundamentals_pit_v1, +total_returns_daily_v1, +sec_filing_events_v2, +sec_nt_live_v1, +ibkr_shortable_vintages (latest_per sym,con), 8 schema-only entries, stock_spread_daily_v1/_v2 stamping.derivable_col=derivable_at (massive/pb5). Signed quantum-reviewer@e60d581; +fomc_calendar_v3_pit (data 5dc14b6d @97281eb); held: earnings_event_bars_events, insider_replay_scores, regime_label_etf_trend_v1, 5 captures. gates_r0 --licences -> e60d581; rest_endpoints regenerated. massive/pa8 plan:P1

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
git push -q private HEAD 2>&1 | tail -1; git log --oneline -1
