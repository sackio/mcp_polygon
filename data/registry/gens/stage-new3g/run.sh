# stage-new3g: thread-quantum-data-13's three entries (126034da; patch_new5.py + entries.json copied unchanged) + sec_13g_filings (stage-sec13g), one gen on live. plan:P20
set -e; cd "$(dirname "$0")/../.."; S=gens/stage-new3g
REGISTRY=$PWD ONLY=option_dollars_by_underlying_pit_v1,regime_label_etf_trend_pit_v1,ggr_distance_pairs_pit_v1 python3 $S/patch_new5.py
cp $S/entries_to_sign.tsv $S/t.tsv; BASE=$PWD/$S/registry_v0.json python3 gens/stage-sec13g/patch.py
cp gens/stage-sec13g/registry_v0.json $S/registry_v0.json; (cat $S/t.tsv; tail -n +2 gens/stage-sec13g/entries_to_sign.tsv) > $S/entries_to_sign.tsv; rm $S/t.tsv
python3 - <<'P'
import json
S='gens/stage-new3g/';c={d['name']:d for d in json.load(open(S+'catalog.json'))['datasets']};L=json.load(open('registry_v0.json'))['datasets'];N=json.load(open(S+'registry_v0.json'))['datasets']
W={'option_dollars_by_underlying_pit_v1':'85150b662065','regime_label_etf_trend_pit_v1':'ec86f3e5433e','ggr_distance_pairs_pit_v1':'c8341be4c598','sec_13g_filings':'170bfde51cb0'}
T={r.split('\t')[0]:r.split('\t')[1][:12] for r in open(S+'entries_to_sign.tsv').read().split('\n')[1:] if r};assert T==W,T
assert len(N)==len(L)+4 and N[:len(L)]==L
json.dump([c[n] for n in W if n!='sec_13g_filings'],open(S+'external_entries.json','w'),indent=1,ensure_ascii=False);print('signed hashes match;',len(N),'entries, the live ones unchanged')
P
