#!/usr/bin/env python3
"""stage-vbtagainst (thread-quantum-navigator-7 525828e3): vbt_panel_bars_v1 gets the list column `against` after `trade`. Run add_column.py on the live store folder BEFORE publishing. BASE = registry it goes on, OUT = where to write. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); N = 'vbt_panel_bars_v1'
OLD = 'e27772633de00feef48a005a255e5e436c5d2363963a6fd31e104d56b868ca92'; E = '7b0b92af04061e6d7db2a79c1e50d1987e24dfd70194541ab86f4f6b81529ad5'
new = json.load(open(f'{G}/entry.json')); assert Q.entry_sha256(new) == E
live = json.load(open(os.environ['BASE'])); al = live.get('aliases') or {}; ds = live['datasets']
i = [x['name'] for x in ds].index(N); assert Q.entry_sha256(ds[i]) == OLD; ds[i] = new
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': al}
Q.validate(out); O = os.environ.get('OUT', G); json.dump(out, open(f'{O}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
open(f'{O}/entries_to_sign.tsv', 'w').write(f'name\tentry_sha256\tnew_or_changed\n{N}\t{E}\tchanged\n')
print(len(ds), 'entries, gen', live['generation'][:12], '->', out['generation'])
