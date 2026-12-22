#!/usr/bin/env python3
"""stage-eor2: earnings_overnight_rank_pit_v1 builder mcp_polygon@90c178b (quantum-data p1q4): a moved earnings date drops off its
old day -- per ticker the newest calendar row visible at the cut within +-45 d of D, then the amc/bmo test (was: the +-10 d filter
first, so CAG's stale 12-18 row beat its 2027-01-06 move seen 12-16). 51,338 -> 50,939 rows. navigator 71608728, massive/p11x. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
e = E['earnings_overnight_rank_pit_v1']; p = e['provenance']['producer']
A, B = '(mcp_polygon@dd18840)', '(per ticker the newest row with report_date within 10 days of D)'
assert p.count(A) == 1 and p.count(B) == 1
p = p.replace(A, '(mcp_polygon@90c178b)').replace(B, '(per ticker the newest row visible then with report_date within 45 days of D, '
    'picked BEFORE the amc/bmo test, so a date moved before the cut drops off its old day; the calendar has no fiscal-period column)')
e['provenance']['producer'] = p
fr = e.get('frontier') or {}
if 'dd18840' in json.dumps(fr):
    e['frontier'] = json.loads(json.dumps(fr).replace('mcp_polygon@dd18840', 'mcp_polygon@90c178b'))
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
