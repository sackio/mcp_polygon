# stage-new2rk: premarket_trades_pit_v1 + finra_short_volume_daily_pit_v1 (new) and dollar_volume_window_rank_pit_v1 (changed), thread-quantum-data-13 06f6b146 + 6d217696; its patch files copied unchanged. One gen on live. plan:P20
set -e; cd "$(dirname "$0")/../.."; S=$PWD/gens/stage-new2rk
REGISTRY=$PWD ONLY=premarket_trades_pit_v1,finra_short_volume_daily_pit_v1 python3 $S/patch_new5.py; cp $S/entries_to_sign.tsv $S/t.tsv; cp $S/registry_v0.json $S/base.json
BASE=$S/base.json DW=/mnt/db/quantum/qf-data/asof/_stage/dnd-1225/v2/dvwin2/out/dollar_volume_window_rank_pit_v1.parquet python3 $S/patch_dvwin2.py
(cat $S/t.tsv; tail -n +2 $S/entries_to_sign.tsv) > $S/u.tsv; mv $S/u.tsv $S/entries_to_sign.tsv; rm $S/t.tsv $S/base.json
python3 - <<'P'
import json
S='gens/stage-new2rk/';c={d['name']:d for d in json.load(open(S+'catalog.json'))['datasets']};L=json.load(open('registry_v0.json'))['datasets'];N=json.load(open(S+'registry_v0.json'))['datasets'];r='dollar_volume_window_rank_pit_v1'
W={'premarket_trades_pit_v1':'652456ac77bd','finra_short_volume_daily_pit_v1':'06d735d59fe2',r:'38f0da7b88b3'};T={x.split('\t')[0]:x.split('\t')[1][:12] for x in open(S+'entries_to_sign.tsv').read().split('\n')[1:] if x};assert T==W,T
assert len(N)==len(L)+2 and [a['name'] for a,b in zip(L,N) if a!=b]==[r]
json.dump([c[n] for n in W if n!=r],open(S+'external_entries.json','w'),indent=1,ensure_ascii=False);print('signed hashes match;',len(N),'entries, only the ranking changed')
P
rm $S/catalog.json
