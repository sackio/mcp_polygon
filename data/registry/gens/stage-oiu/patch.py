#!/usr/bin/env python3
"""stage-oiu: underlying-keyed open-interest aliases over options_oi_underlying_daily_v1 (serving-only, no entry changes).
options:open_interest is contract-keyed (options_oi_contract_daily_v1, ticker_col contract), so the evolver compile marks it
served-unmapped and blocks 559 stock-keyed rows (all-v36r needs.jsonl). New aliases key by underlying, event_col date
(D = OCC OI from the close of session D-1, public D ~08:00 ET), filter source=snapshot (av rows undercount on ~26/496
underlyings a day, see the entry's TRAP) -> served from 2026-11-10. quantum-navigator ASSIGN 12-18 16:32Z (Ben ask ac4). plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {})
D = 'options_oi_underlying_daily_v1'; e = next(d for d in ds if d['name'] == D)
NOTE = ('options open interest summed over every contract on the underlying, OCC figure from the close of session D-1, public D '
        '~08:00 ET; snapshot rows only (from 2026-11-10); a chain whose capture was incomplete is absent, never zero')
for k, c, what in (('options:open_interest_underlying', 'total_oi', 'calls + puts'), ('options:call_open_interest', 'call_oi', 'calls'),
                   ('options:put_open_interest', 'put_oi', 'puts')):
    assert k not in al and c in e['schema'], k
    al[k] = {'dataset': D, 'col': c, 'event_col': 'date', 'ticker_col': 'underlying', 'filter': {'source': 'snapshot'}, 'note': f'{what}: {NOTE}'}
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
