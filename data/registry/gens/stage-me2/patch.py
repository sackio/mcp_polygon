#!/usr/bin/env python3
"""Stage gen me2 (12-07): mind_events_v1 planted_future on the sentinel the store holds (stream_seq int 4070908800000000000; the string
'__planted__' never matches an int64 key; navigator-9 989a2627). Storage stripped until quantum-data rebuilds with event_time = first_seen_ns
(store had +18000 s). ME_STORE=<loc> puts storage back. Usage: QF_PIPELINE=<qf> [BASE=<reg>] patch.py"""
import json, os, sys
sys.path.insert(0, os.environ['QF_PIPELINE']); from qfdata.asof import registry as Q
G = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(G))
live = json.load(open(os.environ.get('BASE') or f'{R}/registry_v0.json')); old = {d['name']: Q.entry_sha256(d) for d in live['datasets']}
for d in live['datasets']:
    if d['name'] == 'mind_events_v1':
        d['planted_future'] = {'key': {'stream_seq': 4070908800000000000}}
        if os.environ.get('ME_STORE'): d['mode'] = 'reference'; d['storage'] = {'format': 'versions', 'location': os.environ['ME_STORE']}
        else: d.pop('storage', None); d.pop('mode', None)
ds = live['datasets']; al = live.get('aliases')
out = {'registry_version': live['registry_version'], 'generation': Q.generation(ds, al) if al else Q.generation(ds), 'datasets': ds, **({'aliases': al} if al else {})}
Q.validate(out); json.dump(out, open(f'{G}/registry_v0.json', 'w'), indent=1, ensure_ascii=False)
with open(f'{G}/entries_to_sign.tsv', 'w') as fh:
    fh.write('name\tentry_sha256\tnew_or_changed\n')
    for d in ds:
        h = Q.entry_sha256(d)
        if old.get(d['name']) != h: fh.write(f"{d['name']}\t{h}\tchanged\n")
print('gen', out['generation']); print(open(f'{G}/entries_to_sign.tsv').read())
