#!/usr/bin/env python3
"""stage-p0vk2: serving-only gen. Drops every alias serving macro_surprise_alfred_v1 other than first_print (fcst_mean12 = trailing-12
first-print mean, a MODEL consensus, and surprise/surprise_z against it) and asof:MACRO:fed_odds / fed_funds_prob (a rate, not a
probability): a strategy naming a survey consensus or a probability would get a different quantity. Those names gap as not-held.
quantum-navigator ruling 12-18 18:03Z (thread-quantum-navigator-1). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); ds = live['datasets']; al = dict(live['aliases'])
drop = sorted([k for k, v in al.items() if v['dataset'] == 'macro_surprise_alfred_v1' and v['col'] != 'first_print']
              + ['asof:MACRO:fed_odds', 'asof:MACRO:fed_funds_prob'])
for k in drop: del al[k]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{G}/dropped.txt', 'w').write('\n'.join(drop) + '\n'); print('gen', out['generation'], 'dropped', len(drop))
