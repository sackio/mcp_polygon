#!/usr/bin/env python3
"""stage-esf: ticker_sector_pit_v1 gains etf_stated_factor (quantum-data 3d480078 ASSIGN, Ben #quantum-navigator 12-22 11:49 via
navigator a1800938: "factors"; rule over the fund name, no typed list). plan:P20
  etf_stated_factor = the one factor an ETF's name states (momentum | value | growth | quality | low volatility | size | high beta;
  case-insensitive word regex, builders/cs_universe_sector_v1.py FACTOR), null when none or more than one is stated, null for
  leveraged / inverse funds (levinv_class.hit). Names from ticker_snapshots_monthend type ETF; a version per ticker where the value
  changes, stamped with that file's available_at (every snap through 2026-10-31 carries 2026-11-02 09:02 ET, so no factor row is
  visible before then). Rows at an existing key keep every stored column; a factor-only row copies the newest sector row before it."""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('731bfd8f8aa3'), live['generation']
ds = live['datasets']; al = dict(live.get('aliases') or {})
e = next(d for d in ds if d['name'] == 'ticker_sector_pit_v1')
assert 'etf_stated_factor' not in e['schema']
e['schema'] = dict(e['schema'], etf_stated_factor='string')
p = dict(e['provenance']); p['inputs'] = list(p['inputs']) + ['ticker_snapshots_monthend']
p['producer'] += ("; etf_stated_factor = the single factor the ETF's name states (momentum|value|growth|quality|low volatility|size|"
                  "high beta, word regex), null if none or several or leveraged/inverse (levinv_class.hit); names from "
                  "ticker_snapshots_monthend type ETF, a version where the value changes, stamped with that file's available_at "
                  "(snaps through 2026-10-31: 2026-11-02 09:02 ET); factor-only rows copy the newest sector row before them")
e['provenance'] = p
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
