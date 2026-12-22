#!/usr/bin/env python3
"""stage-sio (on top of live gen 88b7a6e1ab08): short_interest_pit_v1 revisions.outages, one window 2026-12-07..2026-12-22 (qd-rest-pit
mounted no refdata, so the short_interest pull failed while FINRA had published the 2026-11-30 cycle). Needs schema field revisions.outages
(quantum-feed qd/door-outages, chain15); until it reaches the shared checkout, stage with QF_SCHEMA=<that branch's schema>, never publish.
quantum-data b0fb3ac7, navigator fe396b4d. plan:P20"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
if os.environ.get('QF_SCHEMA'): Q.SCHEMA_PATH = os.environ['QF_SCHEMA']
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(f'{R}/registry_v0.json'))
old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
assert live['generation'].startswith('88b7a6e1ab08')
ds = live['datasets']; al = dict(live.get('aliases') or {}); E = {d['name']: d for d in ds}
e = E['short_interest_pit_v1']; assert e['revisions'] == {'class': 'revisable', 'from': '2026-11-25'}, e['revisions']
e['revisions']['outages'] = [{"from": "2026-12-07", "to": "2026-12-22", "why": "qd-rest-pit (CronJob, daily 07:40 ET) failed 12-07..12-21: its pod mounted no refdata, so rest_pit_pull short_interest raised FileNotFoundError on finra_short_interest.parquet; the ';' chain still marked the Job Complete (quantum-data MISTAKE m2m; fix quantum-feed@3f4838d27). FINRA had published the 2026-11-30 cycle 2026-12-10 23:00Z (api_short_interest available_at); first pulled 2026-12-22 13:27Z by qd-si-pull-1222c."}]
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al), 'datasets': ds, 'aliases': dict(sorted(al.items()))}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for x in ds:
        h = Q.entry_sha256(x)
        if old.get(x['name']) != h: fh.write(f"{x['name']}\t{h}\t{'changed' if x['name'] in old else 'new'}\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
