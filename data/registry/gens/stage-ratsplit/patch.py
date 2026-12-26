#!/usr/bin/env python3
"""stage-ratsplit: ratios_pit_v1 provenance names the split-basis fix (quantum-feed cc88d3f05), live in source and store since 2026-12-26 (thread-quantum-data-7 21cc9ac7).
fundamentals_asfiled_v1 provenance.producer replaced by gens/stage-fundprov/producer.txt (thread-quantum-data-16 b38757e2; its gate 93d14a85f is on quantum-feed master). plan:P20. REGISTRY env = registry dir."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.environ.get('REGISTRY') or os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live.get('aliases') or {}); old = {d['name']: Q.entry_sha256(d) for d in ds}
T = ("Rebuilt in full 2026-12-26 with quantum-feed cc88d3f05 (2015-2026): short_interest, diluted_wavg_shares, eps_ttm_ya and the year-ago diluted share count behind it are put on the row date's share basis before any ratio, "
     "using the splits visible by then with basis date < ex-date <= row date (basis date = settlement date for short interest, New York acceptance date for a filing); the split's visible_at joins visible_utc. "
     "Before this, short_interest_pct_float and 1 + eps_growth were off by the split ratio on rows between a split and the next settlement or comparable filing.")
p = {d['name']: d for d in ds}['ratios_pit_v1']['provenance']; assert 'cc88d3f05' not in p['producer']
p['producer'] = p['producer'].rstrip() + ' ' + T
F = open(f'{R}/gens/stage-fundprov/producer.txt').read().split('\n\n---')[0].strip(); assert F.startswith('quantum-feed') and '@93d14a85f' in F and '\n' not in F
{d['name']: d for d in ds}['fundamentals_asfiled_v1']['provenance']['producer'] = F
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        k = Q.entry_sha256(x)
        if old.get(x['name']) != k: fh.write(f"{x['name']}\t{k}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
